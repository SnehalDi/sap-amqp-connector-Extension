package com.mycompany.mule.connectors.sapAMQPConnector.internal;

import static org.mule.runtime.extension.api.annotation.param.MediaType.ANY;
import org.mule.runtime.extension.api.annotation.param.MediaType;
import org.mule.runtime.extension.api.annotation.param.Config;
import org.mule.runtime.extension.api.annotation.param.Connection;
import org.mule.runtime.extension.api.annotation.param.Content;
import org.mule.runtime.extension.api.annotation.param.display.DisplayName;

import javax.jms.ConnectionFactory;
import javax.jms.Session;
import javax.jms.Destination;
import javax.jms.MessageProducer;
import javax.jms.TextMessage;
import org.apache.qpid.jms.JmsConnectionFactory;

import org.mule.runtime.api.connection.ConnectionException;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

// Imports for Manual HTTP Token Request
import org.apache.http.HttpEntity;
import org.apache.http.HttpResponse;
import org.apache.http.NameValuePair;
import org.apache.http.client.entity.UrlEncodedFormEntity;
import org.apache.http.client.methods.HttpPost;
import org.apache.http.impl.client.CloseableHttpClient;
import org.apache.http.impl.client.HttpClients;
import org.apache.http.message.BasicNameValuePair;
import org.apache.http.util.EntityUtils;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.ArrayList;
import java.util.List;
import java.util.Base64;
import java.net.URI;
import java.net.URLEncoder;
import java.io.InputStream;


public class SapAmqpConnectorOperations {

    private final Logger LOGGER = LoggerFactory.getLogger(SapAmqpConnectorOperations.class);
    private final ObjectMapper objectMapper = new ObjectMapper();

    @DisplayName("Publish Message")
    @MediaType(value = ANY, strict = false)
    public void publishMessage(
            @Config SapAmqpConnectorConfiguration config,
            @Connection SapAmqpConnectorConnection connection,
            @Content @DisplayName("Message Payload") Object payload) throws ConnectionException {

        javax.jms.Connection jmsConnection = null;
        Session session = null;
        MessageProducer producer = null;

        try {
            LOGGER.info("=== Starting SAP Event Mesh Connection ===");

            // --- Convert payload to String ---
            String messagePayload = convertPayloadToString(payload);
            LOGGER.info("Message payload converted to String (length: {})", messagePayload.length());

            // --- Fetch or Reuse Access Token ---
            String accessToken = connection.getAccessToken();
            if (accessToken == null) {
                LOGGER.info("No valid token found, fetching new token...");
                accessToken = fetchNewAccessToken(config);
                connection.setAccessToken(accessToken, 3600);
            }

            if (accessToken == null || accessToken.trim().isEmpty()) {
                throw new ConnectionException("Failed to obtain access token.");
            }
            LOGGER.debug("Using OAuth2 access token for authentication");

            // --- Build AMQP WebSocket Connection URL with Explicit Port ---
            String wsUri = config.getUri();
            String connectionUrl;
            
            try {
                URI uri = new URI(wsUri);
                String protocol = uri.getScheme();
                String host = uri.getHost();
                String path = uri.getPath();
                int port = uri.getPort();
                
                String amqpProtocol;
                int targetPort;
                
                if ("wss".equalsIgnoreCase(protocol)) {
                    amqpProtocol = "amqpwss";
                    targetPort = (port > 0) ? port : 443;
                } else if ("ws".equalsIgnoreCase(protocol)) {
                    amqpProtocol = "amqpws";
                    targetPort = (port > 0) ? port : 80;
                } else if ("amqpwss".equalsIgnoreCase(protocol)) {
                    amqpProtocol = "amqpwss";
                    targetPort = (port > 0) ? port : 443;
                } else if ("amqpws".equalsIgnoreCase(protocol)) {
                    amqpProtocol = "amqpws";
                    targetPort = (port > 0) ? port : 80;
                } else {
                    throw new ConnectionException("Unsupported protocol: " + protocol);
                }
                
                // URL encode the Bearer token for the Authorization header
                String encodedToken = URLEncoder.encode("Bearer " + accessToken, "UTF-8");
                
                // Build connection URL with Authorization header
                connectionUrl = String.format(
                    "%s://%s:%d%s?transport.tcpNoDelay=true&transport.ws.httpHeader.Authorization=%s",
                    amqpProtocol, host, targetPort, path, encodedToken
                );
                
                LOGGER.info("Converted WebSocket URL: {}", 
                    connectionUrl.substring(0, Math.min(100, connectionUrl.length())) + "...");
                
            } catch (Exception e) {
                LOGGER.error("Error parsing URI: {}", wsUri, e);
                throw new ConnectionException("Invalid URI format: " + wsUri, e);
            }

            // --- Create JMS Connection Factory ---
            LOGGER.debug("Creating JMS Connection Factory...");
            JmsConnectionFactory factory = new JmsConnectionFactory();
            factory.setRemoteURI(connectionUrl);
            
            // Use client ID as username and token as password
            factory.setUsername(config.getClientId());
            factory.setPassword(accessToken);

            LOGGER.debug("Creating JMS Connection...");
            jmsConnection = factory.createConnection();
            connection.setJmsConnection(jmsConnection);
            jmsConnection.start();
            LOGGER.info("✅ JMS Connection started successfully");

            // --- Create Session and Send Message ---
            session = jmsConnection.createSession(false, Session.AUTO_ACKNOWLEDGE);
            LOGGER.debug("JMS Session created");
            
            Destination queue = session.createQueue(config.getQueuename());
            LOGGER.debug("Destination queue: {}", config.getQueuename());
            
            producer = session.createProducer(queue);
            LOGGER.debug("Message Producer created");

            TextMessage msg = session.createTextMessage(messagePayload);
            producer.send(msg);
            LOGGER.info("✅ Successfully published message to queue: {}", config.getQueuename());

        } catch (javax.jms.JMSException e) {
            String errorMessage = (e.getMessage() != null) ? e.getMessage().toLowerCase() : "";
            LOGGER.error("JMS Error: {}", e.getMessage());
            
            if (errorMessage.contains("unauthorized") || 
                errorMessage.contains("401") ||
                errorMessage.contains("authentication failed") || 
                errorMessage.contains("forbidden") || 
                errorMessage.contains("security exception")) {
                LOGGER.warn("❌ Authentication failed - invalidating token");
                connection.setAccessToken(null, 0);
                throw new ConnectionException("Authentication failed: " + e.getMessage(), e);
            } else {
                LOGGER.error("JMSException occurred", e);
                throw new RuntimeException("Error during JMS operation: " + e.getMessage(), e);
            }
        } catch (Exception e) {
            LOGGER.error("Unexpected error", e);
            if (e instanceof ConnectionException) {
                throw (ConnectionException) e;
            }
            throw new RuntimeException("Unexpected error: " + e.getMessage(), e);
        } finally {
            LOGGER.debug("Closing JMS resources...");
            try { 
                if (producer != null) producer.close(); 
            } catch (javax.jms.JMSException e) { 
                LOGGER.error("Error closing producer", e); 
            }
            try { 
                if (session != null) session.close(); 
            } catch (javax.jms.JMSException e) { 
                LOGGER.error("Error closing session", e); 
            }
            try { 
                connection.disconnect(); 
                LOGGER.debug("JMS Connection closed"); 
            } catch (Exception e) { 
                LOGGER.error("Error closing connection", e); 
            }
        }
    }

    /**
     * Convert various payload types to String for JMS TextMessage
     */
    private String convertPayloadToString(Object payload) throws Exception {
        if (payload == null) {
            return "";
        }
        
        if (payload instanceof String) {
            return (String) payload;
        }
        
        if (payload instanceof byte[]) {
            return new String((byte[]) payload, "UTF-8");
        }
        
        if (payload instanceof InputStream) {
            // Read InputStream to String
            try (InputStream is = (InputStream) payload) {
                return new String(readAllBytes(is), "UTF-8");
            }
        }
        
        // For any other type (Map, List, POJO, etc.), convert to JSON string
        try {
            return objectMapper.writeValueAsString(payload);
        } catch (Exception e) {
            // If JSON serialization fails, use toString()
            LOGGER.warn("Failed to serialize payload to JSON, using toString(): {}", e.getMessage());
            return payload.toString();
        }
    }
    
    /**
     * Read all bytes from InputStream
     */
    private byte[] readAllBytes(InputStream is) throws Exception {
        java.io.ByteArrayOutputStream buffer = new java.io.ByteArrayOutputStream();
        int nRead;
        byte[] data = new byte[1024];
        while ((nRead = is.read(data, 0, data.length)) != -1) {
            buffer.write(data, 0, nRead);
        }
        buffer.flush();
        return buffer.toByteArray();
    }

    /**
     * Fetches a new OAuth2 access token from SAP Event Mesh token endpoint
     */
    private String fetchNewAccessToken(SapAmqpConnectorConfiguration config) throws ConnectionException {
        LOGGER.debug("Fetching OAuth2 token...");
        CloseableHttpClient httpClient = HttpClients.createDefault();
        HttpPost httpPost = new HttpPost(config.getTokenUrl());

        try {
            // Set Basic Authentication header
            String auth = config.getClientId() + ":" + config.getClientSecret();
            String encodedAuth = Base64.getEncoder().encodeToString(auth.getBytes());
            httpPost.setHeader("Authorization", "Basic " + encodedAuth);
            httpPost.setHeader("Content-Type", "application/x-www-form-urlencoded");

            // Set grant_type parameter
            List<NameValuePair> params = new ArrayList<>();
            params.add(new BasicNameValuePair("grant_type", "client_credentials"));
            httpPost.setEntity(new UrlEncodedFormEntity(params));

            LOGGER.debug("Token request to: {}", config.getTokenUrl());
            HttpResponse response = httpClient.execute(httpPost);
            HttpEntity entity = response.getEntity();
            int statusCode = response.getStatusLine().getStatusCode();

            if (statusCode >= 200 && statusCode < 300) {
                String responseBody = EntityUtils.toString(entity);
                
                JsonNode jsonNode = objectMapper.readTree(responseBody);
                if (jsonNode.has("access_token")) {
                    String token = jsonNode.get("access_token").asText();
                    LOGGER.info("✅ Successfully fetched OAuth2 token");
                    return token;
                } else {
                    throw new ConnectionException("Access token not found in response");
                }
            } else {
                String errorBody = EntityUtils.toString(entity);
                LOGGER.error("Token fetch failed - Status: {}, Body: {}", statusCode, errorBody);
                throw new ConnectionException("Failed to fetch token. Status: " + statusCode);
            }
        } catch (Exception e) {
            LOGGER.error("Error during token fetch", e);
            throw new ConnectionException("Error fetching token: " + e.getMessage(), e);
        } finally {
            try {
                httpClient.close();
            } catch (Exception e) {
                LOGGER.error("Error closing HTTP client", e);
            }
        }
    }
}