package com.xxg.natx.common.codec;

import com.xxg.natx.common.protocol.NatxMessage;
import com.xxg.natx.common.protocol.NatxMessageType;
import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.MessageToByteEncoder;
import io.netty.util.CharsetUtil;
import org.json.JSONObject;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.util.Map;

/**
 * Created by wucao on 2019/3/2.
 */
public class NatxMessageEncoder extends MessageToByteEncoder<NatxMessage> {

    // 最大元数据长度限制（1MB）
    private static final int MAX_META_DATA_LENGTH = 1024 * 1024;
    
    // 最大数据长度限制（100MB）
    private static final int MAX_DATA_LENGTH = 100 * 1024 * 1024;

    @Override
    protected void encode(ChannelHandlerContext ctx, NatxMessage msg, ByteBuf out) throws Exception {

        ByteArrayOutputStream byteArrayOutputStream = new ByteArrayOutputStream();
        try (DataOutputStream dataOutputStream = new DataOutputStream(byteArrayOutputStream)) {

            NatxMessageType natxMessageType = msg.getType();
            dataOutputStream.writeInt(natxMessageType.getCode());

            // 处理 metaData 为 null 的情况
            Map<String, Object> metaData = msg.getMetaData();
            if (metaData == null) {
                metaData = new java.util.HashMap<>();
            }
            
            JSONObject metaDataJson = new JSONObject(metaData);
            byte[] metaDataBytes = metaDataJson.toString().getBytes(CharsetUtil.UTF_8);
            
            // 检查元数据大小
            if (metaDataBytes.length > MAX_META_DATA_LENGTH) {
                throw new IllegalArgumentException("MetaData too large: " + metaDataBytes.length + 
                    " bytes (max allowed: " + MAX_META_DATA_LENGTH + ")");
            }
            
            dataOutputStream.writeInt(metaDataBytes.length);
            dataOutputStream.write(metaDataBytes);

            if (msg.getData() != null && msg.getData().length > 0) {
                // 检查数据大小
                if (msg.getData().length > MAX_DATA_LENGTH) {
                    throw new IllegalArgumentException("Data too large: " + msg.getData().length + 
                        " bytes (max allowed: " + MAX_DATA_LENGTH + ")");
                }
                dataOutputStream.write(msg.getData());
            }

            byte[] data = byteArrayOutputStream.toByteArray();
            
            // 检查总长度是否超过 int 范围（理论上不会，因为上面已经限制了）
            if (data.length > Integer.MAX_VALUE - 4) {
                throw new IllegalArgumentException("Message too large: " + data.length + " bytes");
            }
            
            out.writeInt(data.length);
            out.writeBytes(data);
        }

    }

}
