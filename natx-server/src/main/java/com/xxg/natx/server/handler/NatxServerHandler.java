package com.xxg.natx.server.handler;

import com.xxg.natx.common.exception.NatxException;
import com.xxg.natx.common.handler.NatxCommonHandler;
import com.xxg.natx.common.protocol.NatxMessage;
import com.xxg.natx.common.protocol.NatxMessageType;
import com.xxg.natx.server.net.TcpServer;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.group.ChannelGroup;
import io.netty.channel.group.DefaultChannelGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.handler.codec.bytes.ByteArrayDecoder;
import io.netty.handler.codec.bytes.ByteArrayEncoder;
import io.netty.handler.timeout.IdleStateHandler;
import io.netty.util.concurrent.GlobalEventExecutor;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Created by wucao on 2019/2/27.
 */
public class NatxServerHandler extends NatxCommonHandler {

    // 全局端口占用管理，防止多个客户端使用相同端口
    private static final Map<Integer, String> portClientMap = new ConcurrentHashMap<>();
    
    // 代理连接超时配置（单位：秒）- 比控制连接更长
    private static final int PROXY_READER_IDLE_TIME = 600;   // 读空闲：10分钟
    private static final int PROXY_WRITER_IDLE_TIME = 300;   // 写空闲：5分钟
    private static final int PROXY_ALL_IDLE_TIME = 0;        // 读写都空闲：不启用

    private TcpServer remoteConnectionServer = new TcpServer();

    // 改为实例变量，每个客户端独立管理自己的远程连接
    private ChannelGroup channels = new DefaultChannelGroup(GlobalEventExecutor.INSTANCE);

    private String password;
    private int port;

    private boolean register = false;
    
    // 客户端唯一标识
    private String clientId;

    public NatxServerHandler(String password) {
        this.password = password;
    }

    @Override
    public void channelActive(ChannelHandlerContext ctx) throws Exception {
        // 生成客户端ID
        this.clientId = ctx.channel().id().asShortText();
        super.channelActive(ctx);
    }

    @Override
    public void channelRead(ChannelHandlerContext ctx, Object msg) throws Exception {

        NatxMessage natxMessage = (NatxMessage) msg;
        if (natxMessage.getType() == NatxMessageType.REGISTER) {
            processRegister(natxMessage);
        } else if (register) {
            if (natxMessage.getType() == NatxMessageType.DISCONNECTED) {
                processDisconnected(natxMessage);
            } else if (natxMessage.getType() == NatxMessageType.DATA) {
                processData(natxMessage);
            } else if (natxMessage.getType() == NatxMessageType.KEEPALIVE) {
                // 心跳包, 不处理
            } else {
                throw new NatxException("Unknown type: " + natxMessage.getType());
            }
        } else {
            ctx.close();
        }
    }

    @Override
    public void channelInactive(ChannelHandlerContext ctx) throws Exception {
        // 关闭该客户端的远程监听端口
        remoteConnectionServer.close();
        // 关闭该客户端的所有远程连接
        channels.close();
        // 释放端口占用
        if (register && port > 0) {
            portClientMap.remove(port);
            System.out.println("[Client:" + clientId + "] Released port: " + port);
        }
        if (register) {
            System.out.println("[Client:" + clientId + "] Disconnected, stop server on port: " + port);
        }
    }

    /**
     * if natxMessage.getType() == NatxMessageType.REGISTER
     */
    private void processRegister(NatxMessage natxMessage) {
        HashMap<String, Object> metaData = new HashMap<>();
        boolean shouldClose = false;

        // 检查 metaData 是否为空
        if (natxMessage.getMetaData() == null) {
            metaData.put("success", false);
            metaData.put("reason", "Invalid register message: metaData is null");
            System.out.println("[Client:" + clientId + "] Register failed: metaData is null");
            shouldClose = true;
        } else {
            // 安全地获取 password
            Object passwordObj = natxMessage.getMetaData().get("password");
            if (passwordObj == null) {
                metaData.put("success", false);
                metaData.put("reason", "Invalid register message: password is required");
                System.out.println("[Client:" + clientId + "] Register failed: password is missing");
                shouldClose = true;
            } else {
                String password = passwordObj.toString();
                if (this.password != null && !this.password.equals(password)) {
                    metaData.put("success", false);
                    metaData.put("reason", "Token is wrong");
                    shouldClose = true;
                } else {
                    // 检查 port 是否存在
                    Object portObj = natxMessage.getMetaData().get("port");
                    if (portObj == null) {
                        metaData.put("success", false);
                        metaData.put("reason", "Invalid register message: port is required");
                        System.out.println("[Client:" + clientId + "] Register failed: port is missing");
                        shouldClose = true;
                    } else {
                        int port = (int) portObj;
                        
                        // 使用 putIfAbsent 原子操作检查并占用端口，避免竞态条件
                        String existingClient = portClientMap.putIfAbsent(port, this.clientId);
                        if (existingClient != null) {
                            metaData.put("success", false);
                            metaData.put("reason", "Port " + port + " is already used by client: " + existingClient);
                            System.out.println("[Client:" + clientId + "] Port conflict: port " + port + " is used by client: " + existingClient);
                            shouldClose = true;
                        } else {
                            try {
                                NatxServerHandler thisHandler = this;
                                remoteConnectionServer.bind(port, new ChannelInitializer<SocketChannel>() {
                                    @Override
                                    public void initChannel(SocketChannel ch) throws Exception {
                                        // 为代理连接添加较长的超时时间
                                        ch.pipeline().addLast(
                                            new IdleStateHandler(PROXY_READER_IDLE_TIME, PROXY_WRITER_IDLE_TIME, PROXY_ALL_IDLE_TIME),
                                            new ByteArrayDecoder(), 
                                            new ByteArrayEncoder(), 
                                            new RemoteProxyHandler(thisHandler)
                                        );
                                        channels.add(ch);
                                    }
                                });

                                metaData.put("success", true);
                                this.port = port;
                                register = true;
                                System.out.println("[Client:" + clientId + "] Register success, start server on port: " + port);
                            } catch (Exception e) {
                                // 绑定失败，释放端口占用
                                portClientMap.remove(port);
                                metaData.put("success", false);
                                metaData.put("reason", e.getMessage());
                                e.printStackTrace();
                                shouldClose = true;
                            }
                        }
                    }
                }
            }
        }

        // 发送注册结果
        NatxMessage sendBackMessage = new NatxMessage();
        sendBackMessage.setType(NatxMessageType.REGISTER_RESULT);
        sendBackMessage.setMetaData(metaData);
        
        if (shouldClose) {
            // 注册失败，等待消息发送完成后再关闭连接
            System.out.println("[Client:" + clientId + "] Client register error: " + metaData.get("reason"));
            ctx.writeAndFlush(sendBackMessage).addListener(future -> ctx.close());
        } else {
            // 注册成功，直接发送
            ctx.writeAndFlush(sendBackMessage);
        }
    }

    /**
     * if natxMessage.getType() == NatxMessageType.DATA
     */
    private void processData(NatxMessage natxMessage) {
        channels.writeAndFlush(natxMessage.getData(), channel -> channel.id().asLongText().equals(natxMessage.getMetaData().get("channelId")));
    }

    /**
     * if natxMessage.getType() == NatxMessageType.DISCONNECTED
     * @param natxMessage
     */
    private void processDisconnected(NatxMessage natxMessage) {
        channels.close(channel -> channel.id().asLongText().equals(natxMessage.getMetaData().get("channelId")));
    }
}
