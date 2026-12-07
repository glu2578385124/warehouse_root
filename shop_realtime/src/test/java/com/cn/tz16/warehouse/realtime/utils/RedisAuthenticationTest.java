package com.cn.tz16.warehouse.realtime.utils;

import org.junit.Test;
import redis.clients.jedis.Jedis;

import java.io.*;
import java.net.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.*;

public class RedisAuthenticationTest {
    @Test(timeout = 12000)
    public void authenticatesBeforeUsingPooledConnections() throws Exception {
        AtomicReference<String> firstCommand = new AtomicReference<>();
        ServerSocket server = new ServerSocket(0, 10, InetAddress.getByName("127.0.0.1"));
        Thread acceptor = new Thread(() -> {
            while (!server.isClosed()) {
                try {
                    Socket socket = server.accept();
                    Thread handler = new Thread(() -> serve(socket, firstCommand));
                    handler.setDaemon(true);
                    handler.start();
                } catch (IOException ignored) { }
            }
        });
        acceptor.setDaemon(true);
        acceptor.start();
        Path settings = Files.createTempFile("redis-auth-", ".properties");
        Files.write(settings, Arrays.asList("host=127.0.0.1", "port=" + server.getLocalPort(), "timeout=1000", "password=test-only-redis-password"), StandardCharsets.UTF_8);
        String previousSetting = System.getProperty("redis.config.file");
        System.setProperty("redis.config.file", settings.toString());
        try {
            String value = null;
            Exception failure = null;
            try {
                try (Jedis jedis = RedisUtil$.MODULE$.getJedis()) {
                    value = jedis.hget("shop:uv", "20261201");
                }
            } catch (Exception error) {
                failure = error;
            }
            assertEquals("Authenticate before borrowing a connection", "AUTH", firstCommand.get());
            assertNull("An authenticated Redis read should succeed", failure);
            assertEquals("42", value);
        } finally {
            if (previousSetting == null) System.clearProperty("redis.config.file");
            else System.setProperty("redis.config.file", previousSetting);
            Files.deleteIfExists(settings);
            server.close();
        }
    }

    private static void serve(Socket socket, AtomicReference<String> firstCommand) {
        try (Socket connection = socket) {
            BufferedReader input = new BufferedReader(new InputStreamReader(connection.getInputStream(), StandardCharsets.UTF_8));
            OutputStream output = connection.getOutputStream();
            boolean authenticated = false;
            String line;
            while ((line = input.readLine()) != null) {
                int count = Integer.parseInt(line.substring(1));
                List<String> args = new ArrayList<>();
                for (int i = 0; i < count; i++) {
                    int size = Integer.parseInt(input.readLine().substring(1));
                    char[] chars = new char[size];
                    int offset = 0;
                    while (offset < size) {
                        int read = input.read(chars, offset, size - offset);
                        if (read < 0) return;
                        offset += read;
                    }
                    input.readLine();
                    args.add(new String(chars));
                }
                String command = args.get(0).toUpperCase(Locale.ROOT);
                firstCommand.compareAndSet(null, command);
                String reply;
                if (command.equals("AUTH")) {
                    authenticated = args.size() == 2 && args.get(1).equals("test-only-redis-password");
                    reply = authenticated ? "+OK\r\n" : "-ERR invalid password\r\n";
                } else if (!authenticated) reply = "-NOAUTH Authentication required.\r\n";
                else if (command.equals("HGET")) reply = "$2\r\n42\r\n";
                else reply = "+PONG\r\n";
                output.write(reply.getBytes(StandardCharsets.UTF_8));
                output.flush();
            }
        } catch (IOException ignored) { }
    }
}
