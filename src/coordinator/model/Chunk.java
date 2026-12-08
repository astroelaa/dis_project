
package coordinator.model;

public class Chunk {

    private final long id;
    private final long from;
    private final long to;

    public Chunk(long id, long from, long to) {
        this.id = id;
        this.from = from;
        this.to = to;
    }

    public long getId() {
        return id;
    }

    public long getFrom() {
        return from;
    }

    public long getTo() {
        return to;
    }

    @Override
    public String toString() {
        return "Chunk{" +
                "id=" + id +
                ", from=" + from +
                ", to=" + to +
                '}';
    }
}
