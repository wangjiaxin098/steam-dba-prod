package com.stream.realtime.lululemon.API2.utis;

import com.alibaba.fastjson2.JSONObject;
import com.google.gson.JsonObject;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.kafka.common.protocol.types.Field;

import java.time.Duration;

public class WithWatermarkDa {




    public static SingleOutputStreamOperator<JSONObject> addWatermark(
            SingleOutputStreamOperator<JSONObject>dataStream, String timestampField,Duration duration){

        return dataStream.assignTimestampsAndWatermarks(
                WatermarkStrategy.<JSONObject>forBoundedOutOfOrderness(duration)
                        .withTimestampAssigner((element, recordTimestamp) ->
                        {
                            Long tsValue = element.getLong(timestampField);

                            if (tsValue==null){
                                return System.currentTimeMillis();
                            }

                            if (tsValue<1_000_000_000_000L){
                                return tsValue*1000L;
                            }else {
                                return tsValue;
                            }

                        }
                )
        );
    }


    //        SingleOutputStreamOperator<JSONObject> withWatermark = kafkaStr2Json
//                .assignTimestampsAndWatermarks(
//
//                        WatermarkStrategy.<JSONObject>forBoundedOutOfOrderness(Duration.ofSeconds(5))
//                                .withTimestampAssigner((event, recordTimestamp) -> {
//
//                                    return event.getLongValue("timestamp", System.currentTimeMillis());
//                                })
//                )
//                .uid("withWatermark")
//                .name("withWatermark");




}







