
import java.util.concurrent.*;

public class ExpiringHashMap<K, V> {
  private final ConcurrentHashMap<K, ExpiringEntry<V>> map = new ConcurrentHashMap<>();
  private final long expiryTimeMillis;
  private final ScheduledExecutorService cleaner = Executors.newSingleThreadScheduledExecutor();

  public ExpiringHashMap(long expiryTimeMillis) {
    this.expiryTimeMillis = expiryTimeMillis;

    // Periodically remove expired entries
    cleaner.scheduleAtFixedRate(this::removeExpiredEntries, expiryTimeMillis, expiryTimeMillis, TimeUnit.MILLISECONDS);
  }

  // Add a new key-value pair
  public void put(K key, V value) {
    map.put(key, new ExpiringEntry<>(value, System.currentTimeMillis() + expiryTimeMillis));
  }

  // Get a value (returns null if expired or not found)
  public V get(K key) {
    ExpiringEntry<V> entry = map.get(key);
    if (entry == null || System.currentTimeMillis() > entry.expiryTime) {
      map.remove(key);
      return null;
    }
    return entry.value;
  }

  // Remove a key manually
  public void remove(K key) {
    map.remove(key);
  }
  public void reset(K key) {
    ExpiringEntry<V> entry = map.get(key);
    if (entry != null) {
      entry.expiryTime = System.currentTimeMillis() + expiryTimeMillis;
    }
  }

  // Cleanup expired entries
  private void removeExpiredEntries() {
    long now = System.currentTimeMillis();
    for (K key : map.keySet()) {
      ExpiringEntry<V> entry = map.get(key);
      if (entry != null && now > entry.expiryTime) {
        map.remove(key);
      }
    }
  }

  // Stop the cleanup thread
  public void shutdown() {
    cleaner.shutdown();
  }

  public boolean containsKey(K albumId) {
    return map.containsKey(albumId);
  }

  // Helper class to store value with expiration time
  private static class ExpiringEntry<V> {
    final V value;
    long expiryTime;

    ExpiringEntry(V value, long expiryTime) {
      this.value = value;
      this.expiryTime = expiryTime;
    }
  }
}
