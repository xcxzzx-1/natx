package com.xxg.natx.client;

import com.xxg.natx.client.handler.NatxClientHandler;
import com.xxg.natx.client.net.TcpConnection;
import com.xxg.natx.common.codec.NatxMessageDecoder;
import com.xxg.natx.common.codec.NatxMessageEncoder;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.socket.SocketChannel;
import io.netty.handler.codec.LengthFieldBasedFrameDecoder;
import io.netty.handler.timeout.IdleStateHandler;

import java.io.IOException;

/**
 * Created by wucao on 2019/2/27.
 */
public class NatxClient {

    // 最大帧长度：100MB + 一些额外空间用于 metaData 和长度字段
    private static final int MAX_FRAME_LENGTH = 100 * 1024 * 1024 + 1024 * 1024;
    
    // 超时配置（单位：秒）- 调整为更宽松的配置
    private static final int READER_IDLE_TIME = 600;   // 读空闲超时：10分钟（增加以容忍更长的空闲）
    private static final int WRITER_IDLE_TIME = 180;   // 写空闲超时：3分钟（发送心跳）
    private static final int ALL_IDLE_TIME = 0;        // 读写都空闲超时：0表示不启用

    public void connect(String serverAddress, int serverPort, String password, int remotePort, String proxyAddress, int proxyPort) throws IOException, InterruptedException {
        TcpConnection natxConnection = new TcpConnection();
        ChannelFuture future = natxConnection.connect(serverAddress, serverPort, new ChannelInitializer<SocketChannel>() {
            @Override
            public void initChannel(SocketChannel ch) throws Exception {
                NatxClientHandler natxClientHandler = new NatxClientHandler(remotePort, password,
                        proxyAddress, proxyPort);
                ch.pipeline().addLast(new LengthFieldBasedFrameDecoder(MAX_FRAME_LENGTH, 0, 4, 0, 4),
                        new NatxMessageDecoder(), new NatxMessageEncoder(),
                        new IdleStateHandler(READER_IDLE_TIME, WRITER_IDLE_TIME, ALL_IDLE_TIME), natxClientHandler);
            }
        });

        // channel close retry connect
        future.addListener(future1 -> new Thread() {
            @Override
            public void run() {
                while (true) {
                    try {
                        connect(serverAddress, serverPort, password, remotePort, proxyAddress, proxyPort);
                        break;
                    } catch (Exception e) {
                        e.printStackTrace();
                        try {
                            Thread.sleep(10000);
                        } catch (InterruptedException e1) {
                            e1.printStackTrace();
                        }
                    }
                }
            }
        }.start());
    }
}
