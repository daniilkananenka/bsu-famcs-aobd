import java.time.Duration;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.AggregateFunction;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.serialization.AbstractDeserializationSchema;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.EventTimeSessionWindows;
import org.apache.flink.streaming.api.windowing.assigners.SlidingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.assigners.TumblingProcessingTimeWindows;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

public class FlinkStream {

    public static class Event {
        public String key;
        public long eventTime;
        public long sendTs;
    }

    static final ObjectMapper JSON = new ObjectMapper();
    static final OutputTag<Event> LATE = new OutputTag<>("late") {};

    static class CountAgg implements AggregateFunction<Event, Long, Long> {
        public Long createAccumulator() { return 0L; }
        public Long add(Event e, Long acc) { return acc + 1; }
        public Long getResult(Long acc) { return acc; }
        public Long merge(Long a, Long b) { return a + b; }
    }

    static class Print extends ProcessWindowFunction<Long, String, String, TimeWindow> {
        final String name;
        Print(String name) { this.name = name; }

        @Override
        public void process(String key, Context ctx, Iterable<Long> count, Collector<String> out) {
            out.collect(String.format("%s %s [%tT.%<tL, %tT.%<tL) %d", name, key, ctx.window().getStart(), ctx.window().getEnd(), count.iterator().next()));
        }
    }

    // опоздавшие - в side output
    static class DropLate extends ProcessFunction<Event, Event> {
        @Override
        public void processElement(Event e, Context ctx, Collector<Event> out) {
            if (e.eventTime < ctx.timerService().currentWatermark()) ctx.output(LATE, e);
            else out.collect(e);
        }
    }

    static class MinuteCount extends KeyedProcessFunction<String, Event, String> {
        MapState<Long, Long> counts;

        @Override
        public void open(OpenContext ctx) {
            counts = getRuntimeContext().getMapState(new MapStateDescriptor<>("counts", Long.class, Long.class));
        }

        @Override
        public void processElement(Event e, Context ctx, Collector<String> out) throws Exception {
            long minute = e.eventTime / 60000 * 60000;
            Long cnt = counts.get(minute);
            cnt = cnt == null ? 1 : cnt + 1;
            counts.put(minute, cnt);
            ctx.timerService().registerEventTimeTimer(minute + 60000);
            out.collect(String.format("{\"key\":\"%s\",\"window\":%d,\"cnt\":%d,\"send_ts\":%d}", e.key, minute, cnt, e.sendTs));
        }

        @Override
        public void onTimer(long ts, OnTimerContext ctx, Collector<String> out) throws Exception {
            counts.remove(ts - 60000);
        }
    }

    public static void main(String[] args) throws Exception {
        String mode = args[0];
        boolean earliest = args.length > 1 && args[1].equals("earliest");
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        KafkaSource<Event> source = KafkaSource.<Event>builder()
                .setBootstrapServers("kafka:29092")
                .setTopics("events")
                .setGroupId("flink-" + mode)
                .setStartingOffsets(earliest ? OffsetsInitializer.earliest() : OffsetsInitializer.latest())
                .setValueOnlyDeserializer(new AbstractDeserializationSchema<Event>() {
                    @Override
                    public Event deserialize(byte[] bytes) throws java.io.IOException {
                        JsonNode n = JSON.readTree(bytes);
                        Event e = new Event();
                        e.key = n.get("key").asText();
                        e.eventTime = n.get("event_time").asLong();
                        e.sendTs = n.get("send_ts").asLong();
                        return e;
                    }
                })
                .build();

        WatermarkStrategy<Event> wm = WatermarkStrategy.<Event>forBoundedOutOfOrderness(Duration.ofSeconds(10))
                .withTimestampAssigner((e, t) -> e.eventTime)
                .withIdleness(Duration.ofSeconds(5));
        DataStream<Event> raw = env.fromSource(source, wm, "kafka");
        SingleOutputStreamOperator<Event> events = raw.process(new DropLate());

        if (mode.equals("windows")) {
            events.keyBy(e -> e.key)
                    .window(TumblingEventTimeWindows.of(Duration.ofMinutes(1)))
                    .aggregate(new CountAgg(), new Print("tumbling")).print();
            events.keyBy(e -> e.key)
                    .window(SlidingEventTimeWindows.of(Duration.ofMinutes(1), Duration.ofSeconds(20)))
                    .aggregate(new CountAgg(), new Print("sliding")).print();
            events.keyBy(e -> e.key)
                    .window(EventTimeSessionWindows.withGap(Duration.ofSeconds(15)))
                    .aggregate(new CountAgg(), new Print("session")).print();
            // по времени обработки
            raw.keyBy(e -> e.key)
                    .window(TumblingProcessingTimeWindows.of(Duration.ofMinutes(1)))
                    .aggregate(new CountAgg(), new Print("proc-tumbling")).print();
        } else {
            events.keyBy(e -> e.key).process(new MinuteCount())
                    .sinkTo(KafkaSink.<String>builder()
                            .setBootstrapServers("kafka:29092")
                            .setRecordSerializer(KafkaRecordSerializationSchema.builder()
                                    .setTopic("flink-out")
                                    .setValueSerializationSchema(new SimpleStringSchema())
                                    .build())
                            .build());
        }

        // счётчик опоздавших
        events.getSideOutput(LATE).map(e -> 1L).keyBy(x -> 0)
                .window(TumblingProcessingTimeWindows.of(Duration.ofSeconds(10)))
                .reduce(Long::sum).map(n -> "late " + n).print();

        env.execute("Flink " + mode);
    }
}
