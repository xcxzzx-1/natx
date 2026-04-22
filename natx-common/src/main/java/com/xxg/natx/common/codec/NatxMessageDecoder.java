package com.xxg.natx.common.codec;

import com.xxg.natx.common.protocol.NatxMessage;
import com.xxg.natx.common.protocol.NatxMessageType;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufUtil;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.MessageToMessageDecoder;
import io.netty.util.CharsetUtil;
import org.json.JSONObject;

import java.util.List;
import java.util.Map;

/**
 * Created by wucao on 2019/3/2.
 */
public class NatxMessageDecoder extends MessageToMessageDecoder<ByteBuf> {

    // 最大元数据长度限制（1MB），防止恶意大包攻击
    private static final int MAX_META_DATA_LENGTH = 1024 * 1024;
    
    // 最大数据长度限制（100MB），适用于大多数代理场景
    private static final int MAX_DATA_LENGTH = 100 * 1024 * 1024;

    @Override
    protected void decode(ChannelHandlerContext ctx, ByteBuf msg, List out) throws Exception {

        int type = msg.readInt();
        NatxMessageType natxMessageType = NatxMessageType.valueOf(type);

        int metaDataLength = msg.readInt();
        
        // 检查元数据长度是否合理
        if (metaDataLength < 0 || metaDataLength > MAX_META_DATA_LENGTH) {
            throw new IllegalArgumentException("Invalid metaData length: " + metaDataLength + 
                " (max allowed: " + MAX_META_DATA_LENGTH + ")");
        }
        
        CharSequence metaDataString = msg.readCharSequence(metaDataLength, CharsetUtil.UTF_8);
        JSONObject jsonObject = new JSONObject(metaDataString.toString());
        Map<String, Object> metaData = jsonObject.toMap();

        byte[] data = null;
        if (msg.isReadable()) {
            int dataLength = msg.readableBytes();
            // 检查数据长度是否合理
            if (dataLength > MAX_DATA_LENGTH) {
                throw new IllegalArgumentException("Data too large: " + dataLength + 
                    " bytes (max allowed: " + MAX_DATA_LENGTH + ")");
            }
            data = ByteBufUtil.getBytes(msg);
        }

        NatxMessage natxMessage = new NatxMessage();
        natxMessage.setType(natxMessageType);
        natxMessage.setMetaData(metaData);
        natxMessage.setData(data);

        out.add(natxMessage);
    }

}
