ใน Kafka การสร้าง reply topics ที่ลบอัตโนมัติทำได้หลายวิธี ครับ แนะนำ pattern เหล่านี้:

## 1. ใช้ Temporary Topics (แนะนำ)
```csharp
public class AutoDeleteReplyTopicService
{
    private readonly IAdminClient _adminClient;
    private readonly string _topicPrefix = "reply-temp-";

    public async Task<string> CreateTemporaryReplyTopic(string correlationId)
    {
        var topicName = $"{_topicPrefix}{correlationId}-{DateTimeOffset.UtcNow.ToUnixTimeMilliseconds()}";
        
        var topicSpec = new TopicSpecification
        {
            Name = topicName,
            NumPartitions = 1,
            ReplicationFactor = 1,
            Configs = new Dictionary<string, string>
            {
                // ลบอัตโนมัติหลัง 10 นาที
                ["retention.ms"] = "600000",
                // ลบ segment ทันทีเมื่อหมดอายุ
                ["segment.ms"] = "60000",
                // ตรวจสอบการลบทุก 30 วินาที
                ["delete.retention.ms"] = "30000"
            }
        };

        await _adminClient.CreateTopicsAsync(new[] { topicSpec });
        
        // รอให้ topic พร้อม
        await Task.Delay(2000);
        
        // ตั้ง timer ลบ topic (backup plan)
        _ = Task.Run(async () =>
        {
            await Task.Delay(TimeSpan.FromMinutes(15)); // รอเพิ่มเติม
            await DeleteTopicSafely(topicName);
        });

        return topicName;
    }

    private async Task DeleteTopicSafely(string topicName)
    {
        try
        {
            await _adminClient.DeleteTopicsAsync(new[] { topicName });
        }
        catch (DeleteTopicsException ex)
        {
            // Log แต่ไม่ throw เพราะ topic อาจถูกลบไปแล้ว
            Console.WriteLine($"Could not delete topic {topicName}: {ex.Message}");
        }
    }
}
```

## 2. Request/Reply with Auto-cleanup
```csharp
public class AutoCleanupRequestReply
{
    private readonly IProducer<string, string> _producer;
    private readonly IConsumer<string, string> _consumer;
    private readonly AutoDeleteReplyTopicService _topicService;

    public async Task<string> SendRequestWithAutoCleanup(string requestTopic, string request, TimeSpan timeout)
    {
        var correlationId = Guid.NewGuid().ToString();
        var replyTopic = await _topicService.CreateTemporaryReplyTopic(correlationId);
        
        try
        {
            // Subscribe reply topic
            _consumer.Subscribe(replyTopic);
            await Task.Delay(1000); // รอ consumer พร้อม

            // ส่ง request พร้อม reply topic
            await _producer.ProduceAsync(requestTopic, new Message<string, string>
            {
                Key = correlationId,
                Value = request,
                Headers = new Headers
                {
                    ["reply-topic"] = Encoding.UTF8.GetBytes(replyTopic),
                    ["correlation-id"] = Encoding.UTF8.GetBytes(correlationId)
                }
            });

            // รอ reply
            using var cts = new CancellationTokenSource(timeout);
            
            while (!cts.Token.IsCancellationRequested)
            {
                var result = _consumer.Consume(1000);
                
                if (result?.Message?.Key == correlationId)
                {
                    return result.Message.Value;
                }
            }
            
            throw new TimeoutException("No reply received");
        }
        finally
        {
            // ลบ topic ทันทีหลังใช้เสร็จ
            _ = Task.Run(async () =>
            {
                await Task.Delay(5000); // รอให้ consumer ปิดเสร็จ
                await _topicService.DeleteTopicSafely(replyTopic);
            });
        }
    }
}
```

## 3. ใช้ Shared Reply Topic with TTL
```csharp
public class SharedReplyTopicManager
{
    private readonly IAdminClient _adminClient;
    private readonly Timer _cleanupTimer;
    private readonly string _sharedReplyTopic = "shared-reply-topic";

    public SharedReplyTopicManager()
    {
        // ตั้ง timer ทำความสะอาดทุก 5 นาที
        _cleanupTimer = new Timer(CleanupExpiredMessages, null, 
            TimeSpan.FromMinutes(5), TimeSpan.FromMinutes(5));
    }

    public async Task EnsureSharedReplyTopicExists()
    {
        try
        {
            var topicSpec = new TopicSpecification
            {
                Name = _sharedReplyTopic,
                NumPartitions = 3,
                ReplicationFactor = 1,
                Configs = new Dictionary<string, string>
                {
                    // เก็บข้อความ 30 นาที
                    ["retention.ms"] = "1800000",
                    // compact ข้อมูลเก่า
                    ["cleanup.policy"] = "delete",
                    // ลบ segment เก่าเร็วขึ้น
                    ["segment.ms"] = "300000"
                }
            };

            await _adminClient.CreateTopicsAsync(new[] { topicSpec });
        }
        catch (CreateTopicsException ex) when (ex.Results[0].Error.Code == ErrorCode.TopicAlreadyExists)
        {
            // Topic มีอยู่แล้ว - ไม่เป็นไร
        }
    }

    private void CleanupExpiredMessages(object state)
    {
        // Logic สำหรับ cleanup messages ที่หมดอายุ
        // สามารถใช้ consumer offset หรือ timestamp ในการตัดสินใจ
    }
}
```

## 4. Dynamic Reply Topic with Cleanup Job
```csharp
public class DynamicReplyTopicManager
{
    private readonly ConcurrentDictionary<string, DateTime> _activeTopics = new();
    private readonly Timer _cleanupTimer;

    public DynamicReplyTopicManager()
    {
        // ทำความสะอาดทุก 10 นาที
        _cleanupTimer = new Timer(CleanupExpiredTopics, null,
            TimeSpan.FromMinutes(10), TimeSpan.FromMinutes(10));
    }

    public async Task<string> CreateReplyTopicWithTTL(string correlationId, TimeSpan ttl)
    {
        var topicName = $"reply-{correlationId}";
        var expiryTime = DateTime.UtcNow.Add(ttl);
        
        // เก็บ track topic และเวลาหมดอายุ
        _activeTopics.TryAdd(topicName, expiryTime);

        var config = new Dictionary<string, string>
        {
            ["retention.ms"] = ((int)ttl.TotalMilliseconds).ToString(),
            ["segment.ms"] = "60000",
            ["cleanup.policy"] = "delete"
        };

        var topicSpec = new TopicSpecification
        {
            Name = topicName,
            NumPartitions = 1,
            ReplicationFactor = 1,
            Configs = config
        };

        await _adminClient.CreateTopicsAsync(new[] { topicSpec });
        return topicName;
    }

    private async void CleanupExpiredTopics(object state)
    {
        var now = DateTime.UtcNow;
        var expiredTopics = _activeTopics
            .Where(kvp => kvp.Value < now)
            .Select(kvp => kvp.Key)
            .ToList();

        if (expiredTopics.Any())
        {
            try
            {
                await _adminClient.DeleteTopicsAsync(expiredTopics);
                
                foreach (var topic in expiredTopics)
                {
                    _activeTopics.TryRemove(topic, out _);
                }
            }
            catch (Exception ex)
            {
                Console.WriteLine($"Error cleaning up topics: {ex.Message}");
            }
        }
    }
}
```

## 5. Complete Implementation Example
```csharp
public class AutoCleanupKafkaService
{
    private readonly IProducer<string, string> _producer;
    private readonly DynamicReplyTopicManager _topicManager;

    public async Task<string> RequestReplyWithAutoCleanup(string requestTopic, string message)
    {
        var correlationId = Guid.NewGuid().ToString();
        var replyTopic = await _topicManager.CreateReplyTopicWithTTL(
            correlationId, 
            TimeSpan.FromMinutes(10)
        );

        // สร้าง consumer สำหรับ reply topic นี้เท่านั้น
        var consumerConfig = new ConsumerConfig
        {
            GroupId = $"reply-group-{correlationId}",
            BootstrapServers = "localhost:9092",
            AutoOffsetReset = AutoOffsetReset.Earliest,
            EnableAutoCommit = true
        };

        using var replyConsumer = new ConsumerBuilder<string, string>(consumerConfig).Build();
        
        try
        {
            replyConsumer.Subscribe(replyTopic);
            await Task.Delay(1500); // รอ consumer พร้อม

            // ส่ง request
            await _producer.ProduceAsync(requestTopic, new Message<string, string>
            {
                Key = correlationId,
                Value = message,
                Headers = new Headers
                {
                    ["reply-topic"] = Encoding.UTF8.GetBytes(replyTopic),
                    ["correlation-id"] = Encoding.UTF8.GetBytes(correlationId)
                }
            });

            // รอ reply
            using var cts = new CancellationTokenSource(TimeSpan.FromMinutes(5));
            
            while (!cts.Token.IsCancellationRequested)
            {
                var result = replyConsumer.Consume(2000);
                
                if (result?.Message != null && result.Message.Key == correlationId)
                {
                    return result.Message.Value;
                }
            }
            
            throw new TimeoutException("Reply timeout");
        }
        finally
        {
            replyConsumer.Close();
            
            // ลบ topic หลังใช้เสร็จทันที (optional)
            _ = Task.Run(async () =>
            {
                await Task.Delay(10000); // รอให้ consumer ปิดสนิท
                await _topicManager.DeleteTopicSafely(replyTopic);
            });
        }
    }
}
```

## แนวทางที่แนะนำ:

1. **ใช้ retention.ms** - วิธีที่ดีที่สุดเพราะ Kafka จัดการเอง
2. **สร้าง topic ก่อน consume** - ป้องกัน error หาไม่เจอ
3. **ใช้ unique correlation ID** - แยกแยะ reply ได้ชัดเจน
4. **รอ consumer พร้อม** - ป้องกัน timing issues
5. **มี cleanup job** - backup plan สำหรับลบ topic

ควรใช้วิธีไหนขึ้นอยู่กับ use case ของคุณครับ หากต้องการ high throughput แนะนำใช้ shared reply topic แต่หากต้องการ isolation ใช้ temporary topics ดีกว่า