package dev.deepdive;

public class App {
    public static void main(String[] args) throws Exception {
        String demo = args.length == 0 ? "all" : args[0];
        switch (demo) {
            case "streams" -> StreamsDemo.run();
            case "outbox" -> OutboxDemo.run();
            case "all" -> {
                StreamsDemo.run();
                OutboxDemo.run();
            }
            default -> throw new IllegalArgumentException("Use all, streams, or outbox");
        }
    }
}
