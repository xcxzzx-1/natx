package com.xxg.natx.common.handler;

import com.xxg.natx.common.protocol.NatxMessage;
import com.xxg.natx.common.protocol.NatxMessageType;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.handler.timeout.IdleState;
import io.netty.handler.timeout.IdleStateEvent;

/**
 * Created by wucao on 2019/2/28.
 */
public class NatxCommonHandler extends ChannelInboundHandlerAdapter {

    protected ChannelHandlerContext ctx;

    public ChannelHandlerContext getCtx() {
        return ctx;
    }

    @Override
    public void channelActive(ChannelHandlerContext ctx) throws Exception {
        this.ctx = ctx;
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) throws Exception {
        System.out.println("Exception caught ...");
        cause.printStackTrace();
    }

    @Override
    public void userEventTriggered(ChannelHandlerContext ctx, Object evt) throws Exception {
        if (evt instanceof IdleStateEvent) {
            IdleStateEvent e = (IdleStateEvent) evt;
            if (e.state() == IdleState.READER_IDLE) {
                // 读空闲：长时间未收到数据，可能是网络问题或对端已断开
                System.out.println("[" + ctx.channel().id().asShortText() + "] Read idle timeout, closing connection.");
                ctx.close();
            } else if (e.state() == IdleState.WRITER_IDLE) {
                // 写空闲：长时间未发送数据，发送心跳包保持连接活跃
                NatxMessage natxMessage = new NatxMessage();
                natxMessage.setType(NatxMessageType.KEEPALIVE);
                ctx.writeAndFlush(natxMessage).addListener(future -> {
                    if (future.isSuccess()) {
                        System.out.println("[" + ctx.channel().id().asShortText() + "] Heartbeat sent.");
                    } else {
                        System.out.println("[" + ctx.channel().id().asShortText() + "] Heartbeat failed: " + future.cause().getMessage());
                    }
                });
            }
        }
        super.userEventTriggered(ctx, evt);
    }
}
