package com.xxg.natx.server;

import com.xxg.natx.common.codec.NatxMessageDecoder;
import com.xxg.natx.common.codec.NatxMessageEncoder;
import com.xxg.natx.server.handler.NatxServerHandler;
import com.xxg.natx.server.net.TcpServer;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.socket.SocketChannel;
import io.netty.handler.codec.LengthFieldBasedFrameDecoder;
import io.netty.handler.timeout.IdleStateHandler;

/**
 * Created by wucao on 2019/2/27.
 */
public class NatxServer {

    // 最大帧长度：100MB + 一些额外空间用于 metaData 和长度字段
    private static final int MAX_FRAME_LENGTH = 100 * 1024 * 1024 + 1024 * 1024;
    
    // 超时配置（单位：秒）- 调整为更宽松的配置
    private static final int READER_IDLE_TIME = 600;   // 读空闲超时：10分钟（增加以容忍更长的空闲）
    private static final int WRITER_IDLE_TIME = 180;   // 写空闲超时：3分钟（发送心跳）
    private static final int ALL_IDLE_TIME = 0;        // 读写都空闲超时：0表示不启用

    public void start(int port, String password) throws InterruptedException {

        TcpServer natxClientServer = new TcpServer();
        natxClientServer.bind(port, new ChannelInitializer<SocketChannel>() {
            @Override
            public void initChannel(SocketChannel ch)
                    throws Exception {
                NatxServerHandler natxServerHandler = new NatxServerHandler(password);
                // LengthFieldBasedFrameDecoder 参数：
                // maxFrameLength: 最大帧长度
                // lengthFieldOffset: 长度字段偏移量（0）
                // lengthFieldLength: 长度字段长度（4字节）
                // lengthAdjustment: 长度调整值（0）
                // initialBytesToStrip: 跳过的初始字节数（0，保留长度字段）
                ch.pipeline().addLast(new LengthFieldBasedFrameDecoder(MAX_FRAME_LENGTH, 0, 4, 0, 4),
                        new NatxMessageDecoder(), new NatxMessageEncoder(),
                        new IdleStateHandler(READER_IDLE_TIME, WRITER_IDLE_TIME, ALL_IDLE_TIME), natxServerHandler);
            }
        });
    }
}
