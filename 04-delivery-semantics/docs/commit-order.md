# At-most-once and at-least-once delivery

**Level:** SDE1 + SDE2 · [Project lab](../README.md)

```text
commit → crash → work skipped
work → crash → no commit → work can repeat
```

Committing first risks losing work if the process crashes after the commit but before the effect. Committing only after successful processing allows replay when the effect succeeds but the commit does not. The demo simulates both windows by stopping before one of the steps and restarting the same group. It assumes the relevant records are retained and the producer's original write was durable.

<!-- snippet: 04-delivery-semantics/src/main/java/dev/deepdive/App.java#commit-order -->

[Open App.java on GitHub (lines 28–31)](../src/main/java/dev/deepdive/App.java#L28-L31)

```java
var lost = processFirst(input, "at-most-" + id, true, true, event -> {});
var afterLoss = processFirst(input, "at-most-" + id, true, false, event -> {});
var firstAttempt = processFirst(input, "at-least-" + id, false, true, System.out::println);
var redelivery = processFirst(input, "at-least-" + id, false, false, System.out::println);
```

<!-- /snippet -->

**Try it:** Run the lab and identify which event is skipped and which is redelivered.
