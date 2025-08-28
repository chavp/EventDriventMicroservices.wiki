Request/Reply pattern ใน Kafka ด้วย C# ซึ่งเป็นรูปแบบที่ใช้สำหรับการสื่อสารแบบ synchronous นี่คือตัวอย่าง **Kafka Request/Reply Pattern** ใน C# ที่สมบูรณ์! 

## 🔥 จุดเด่นของ Pattern นี้:

### **🏗️ Architecture:**
```
Client → Request Topic → Server → Reply Topic → Client
```

### **📡 KafkaRequestReplyClient:**
- ส่ง request พร้อม `ReplyTo` topic
- รอ response แบบ asynchronous
- มี timeout mechanism
- ใช้ `TaskCompletionSource` สำหรับ async/await

### **⚙️ KafkaRequestReplyServer:**
- รับ request จาก topic
- Process ด้วย registered handlers
- ส่ง response กลับไปยัง `ReplyTo` topic
- รองรับ multiple operations

## 🚀 วิธีใช้งาน:

### **1. เริ่ม Server:**
```csharp
var server = new KafkaRequestReplyServer(BOOTSTRAP_SERVERS, "user-service");

// ลงทะเบียน handler
server.RegisterHandler<UserInfoRequest, UserInfoResponse>("GetUserInfo", async (request) => {
    // Business logic here
    return new UserInfoResponse { ... };
});

await server.StartAsync("user-service-requests");
```

### **2. ส่ง Request จาก Client:**
```csharp
var client = new KafkaRequestReplyClient(BOOTSTRAP_SERVERS);

var response = await client.SendRequestAsync<UserInfoResponse>(
    "user-service-requests", 
    "GetUserInfo", 
    new UserInfoRequest { UserId = 123 },
    TimeSpan.FromSeconds(10)
);
```

## 🎯 Features:

### ✅ **Error Handling:**
- Timeout protection
- Unknown operation handling
- Exception propagation

### ✅ **Scalability:**
- Multiple server instances (consumer group)
- Unique reply topics per client
- Correlation ID (RequestId)

### ✅ **Reliability:**
- Manual commit after processing
- Headers สำหรับ metadata
- Proper resource cleanup

## 💡 Use Cases:

1. **Microservices Communication**
2. **API Gateway Pattern**  
3. **Database Query Service**
4. **Calculation Services**
5. **Authentication Services**

## ⚠️ ข้อควรระวัง:

1. **Latency**: สูงกว่า HTTP REST API
2. **Complexity**: ซับซ้อนกว่า simple messaging
3. **Timeout**: ต้องจัดการ timeout อย่างระมัดระวัง
4. **Scale**: Client ต้องมี unique reply topic

รูปแบบนี้เหมาะสำหรับ **distributed systems** ที่ต้องการ **reliable request/response** แต่ไม่ต้องการ HTTP! 🔥

***

```csharp
using System;
using System.Collections.Concurrent;
using System.Threading;
using System.Threading.Tasks;
using Confluent.Kafka;
using Newtonsoft.Json;
using System.Collections.Generic;

// Models สำหรับ Request/Reply
public class RequestMessage
{
    public string RequestId { get; set; }
    public string ReplyTo { get; set; } // Topic ที่ต้องการให้ reply กลับ
    public string Operation { get; set; }
    public Dictionary<string, object> Data { get; set; }
    public DateTime RequestTime { get; set; }
}

public class ResponseMessage
{
    public string RequestId { get; set; }
    public bool Success { get; set; }
    public string Message { get; set; }
    public Dictionary<string, object> Data { get; set; }
    public DateTime ResponseTime { get; set; }
}

// ตัวอย่าง Business Request/Response Models
public class UserInfoRequest
{
    public int UserId { get; set; }
}

public class UserInfoResponse
{
    public int UserId { get; set; }
    public string Name { get; set; }
    public string Email { get; set; }
    public DateTime LastLogin { get; set; }
}

public class OrderCalculationRequest
{
    public List<OrderItem> Items { get; set; }
    public string CouponCode { get; set; }
}

public class OrderItem
{
    public string ProductId { get; set; }
    public int Quantity { get; set; }
    public decimal UnitPrice { get; set; }
}

public class OrderCalculationResponse
{
    public decimal Subtotal { get; set; }
    public decimal Discount { get; set; }
    public decimal Tax { get; set; }
    public decimal Total { get; set; }
}

// Kafka Request/Reply Client
public class KafkaRequestReplyClient : IDisposable
{
    private readonly IProducer<string, string> _producer;
    private readonly IConsumer<string, string> _consumer;
    private readonly string _replyTopic;
    private readonly ConcurrentDictionary<string, TaskCompletionSource<ResponseMessage>> _pendingRequests;
    private readonly CancellationTokenSource _cancellationTokenSource;
    private Task _replyConsumerTask;

    public KafkaRequestReplyClient(string bootstrapServers, string clientId = null)
    {
        clientId ??= Environment.MachineName + "-" + Guid.NewGuid().ToString("N")[..8];
        _replyTopic = $"replies-{clientId}";
        _pendingRequests = new ConcurrentDictionary<string, TaskCompletionSource<ResponseMessage>>();
        _cancellationTokenSource = new CancellationTokenSource();

        // Producer Configuration
        var producerConfig = new ProducerConfig
        {
            BootstrapServers = bootstrapServers,
            ClientId = clientId,
            Acks = Acks.Leader,
            MessageTimeoutMs = 30000
        };

        _producer = new ProducerBuilder<string, string>(producerConfig).Build();

        // Consumer Configuration สำหรับรับ reply
        var consumerConfig = new ConsumerConfig
        {
            BootstrapServers = bootstrapServers,
            GroupId = $"reply-consumer-{clientId}",
            ClientId = clientId,
            AutoOffsetReset = AutoOffsetReset.Latest,
            EnableAutoCommit = true
        };

        _consumer = new ConsumerBuilder<string, string>(consumerConfig).Build();

        // เริ่ม consumer task สำหรับรับ replies
        StartReplyConsumer();
    }

    private void StartReplyConsumer()
    {
        _replyConsumerTask = Task.Run(async () =>
        {
            _consumer.Subscribe(_replyTopic);
            Console.WriteLine($"🎧 Reply consumer started on topic: {_replyTopic}");

            while (!_cancellationTokenSource.Token.IsCancellationRequested)
            {
                try
                {
                    var consumeResult = _consumer.Consume(TimeSpan.FromMilliseconds(1000));
                    if (consumeResult != null)
                    {
                        await HandleReplyAsync(consumeResult);
                    }
                }
                catch (OperationCanceledException)
                {
                    break;
                }
                catch (Exception ex)
                {
                    Console.WriteLine($"❌ Error in reply consumer: {ex.Message}");
                }
            }
        });
    }

    private async Task HandleReplyAsync(ConsumeResult<string, string> consumeResult)
    {
        try
        {
            var response = JsonConvert.DeserializeObject<ResponseMessage>(consumeResult.Value);
            
            if (_pendingRequests.TryRemove(response.RequestId, out var tcs))
            {
                Console.WriteLine($"📨 Received reply for request: {response.RequestId}");
                tcs.SetResult(response);
            }
            else
            {
                Console.WriteLine($"⚠️ Received reply for unknown request: {response.RequestId}");
            }
        }
        catch (Exception ex)
        {
            Console.WriteLine($"❌ Error handling reply: {ex.Message}");
        }
    }

    public async Task<T> SendRequestAsync<T>(string requestTopic, string operation, object requestData, TimeSpan? timeout = null)
    {
        var requestId = Guid.NewGuid().ToString();
        timeout ??= TimeSpan.FromSeconds(30);

        var request = new RequestMessage
        {
            RequestId = requestId,
            ReplyTo = _replyTopic,
            Operation = operation,
            Data = ConvertToDict(requestData),
            RequestTime = DateTime.UtcNow
        };

        var tcs = new TaskCompletionSource<ResponseMessage>();
        _pendingRequests[requestId] = tcs;

        try
        {
            // Send request
            var requestJson = JsonConvert.SerializeObject(request);
            var message = new Message<string, string>
            {
                Key = requestId,
                Value = requestJson,
                Headers = new Headers
                {
                    { "RequestId", System.Text.Encoding.UTF8.GetBytes(requestId) },
                    { "ReplyTo", System.Text.Encoding.UTF8.GetBytes(_replyTopic) },
                    { "Operation", System.Text.Encoding.UTF8.GetBytes(operation) }
                }
            };

            await _producer.ProduceAsync(requestTopic, message);
            Console.WriteLine($"📤 Sent request {requestId} to topic: {requestTopic}");

            // Wait for reply with timeout
            using var timeoutCts = new CancellationTokenSource(timeout.Value);
            var completedTask = await Task.WhenAny(
                tcs.Task,
                Task.Delay(timeout.Value, timeoutCts.Token)
            );

            if (completedTask == tcs.Task)
            {
                var response = await tcs.Task;
                
                if (response.Success)
                {
                    return JsonConvert.DeserializeObject<T>(response.Data["result"].ToString());
                }
                else
                {
                    throw new Exception($"Request failed: {response.Message}");
                }
            }
            else
            {
                _pendingRequests.TryRemove(requestId, out _);
                throw new TimeoutException($"Request {requestId} timed out after {timeout.Value.TotalSeconds} seconds");
            }
        }
        catch (Exception ex)
        {
            _pendingRequests.TryRemove(requestId, out _);
            throw new Exception($"Request failed: {ex.Message}", ex);
        }
    }

    private Dictionary<string, object> ConvertToDict(object obj)
    {
        var json = JsonConvert.SerializeObject(obj);
        return JsonConvert.DeserializeObject<Dictionary<string, object>>(json);
    }

    public void Dispose()
    {
        _cancellationTokenSource?.Cancel();
        _replyConsumerTask?.Wait(TimeSpan.FromSeconds(5));
        _producer?.Dispose();
        _consumer?.Dispose();
        _cancellationTokenSource?.Dispose();
    }
}

// Kafka Request/Reply Server
public class KafkaRequestReplyServer : IDisposable
{
    private readonly IConsumer<string, string> _consumer;
    private readonly IProducer<string, string> _producer;
    private readonly Dictionary<string, Func<object, Task<object>>> _handlers;
    private readonly CancellationTokenSource _cancellationTokenSource;
    private Task _serverTask;

    public KafkaRequestReplyServer(string bootstrapServers, string groupId, string serverId = null)
    {
        serverId ??= Environment.MachineName + "-server-" + Guid.NewGuid().ToString("N")[..8];
        _handlers = new Dictionary<string, Func<object, Task<object>>>();
        _cancellationTokenSource = new CancellationTokenSource();

        // Consumer Configuration
        var consumerConfig = new ConsumerConfig
        {
            BootstrapServers = bootstrapServers,
            GroupId = groupId,
            ClientId = serverId,
            AutoOffsetReset = AutoOffsetReset.Earliest,
            EnableAutoCommit = false
        };

        _consumer = new ConsumerBuilder<string, string>(consumerConfig).Build();

        // Producer Configuration
        var producerConfig = new ProducerConfig
        {
            BootstrapServers = bootstrapServers,
            ClientId = serverId,
            Acks = Acks.Leader
        };

        _producer = new ProducerBuilder<string, string>(producerConfig).Build();
    }

    public void RegisterHandler<TRequest, TResponse>(string operation, Func<TRequest, Task<TResponse>> handler)
    {
        _handlers[operation] = async (requestObj) =>
        {
            var request = JsonConvert.DeserializeObject<TRequest>(requestObj.ToString());
            var response = await handler(request);
            return response;
        };
        
        Console.WriteLine($"📝 Registered handler for operation: {operation}");
    }

    public async Task StartAsync(string requestTopic)
    {
        _consumer.Subscribe(requestTopic);
        Console.WriteLine($"🚀 Request/Reply Server started on topic: {requestTopic}");

        _serverTask = Task.Run(async () =>
        {
            while (!_cancellationTokenSource.Token.IsCancellationRequested)
            {
                try
                {
                    var consumeResult = _consumer.Consume(TimeSpan.FromMilliseconds(1000));
                    if (consumeResult != null)
                    {
                        await ProcessRequestAsync(consumeResult);
                        _consumer.Commit(consumeResult);
                    }
                }
                catch (OperationCanceledException)
                {
                    break;
                }
                catch (Exception ex)
                {
                    Console.WriteLine($"❌ Error processing request: {ex.Message}");
                }
            }
        });

        await _serverTask;
    }

    private async Task ProcessRequestAsync(ConsumeResult<string, string> consumeResult)
    {
        ResponseMessage response = null;
        
        try
        {
            var request = JsonConvert.DeserializeObject<RequestMessage>(consumeResult.Value);
            Console.WriteLine($"📥 Received request {request.RequestId} - Operation: {request.Operation}");

            if (_handlers.TryGetValue(request.Operation, out var handler))
            {
                var result = await handler(request.Data);
                
                response = new ResponseMessage
                {
                    RequestId = request.RequestId,
                    Success = true,
                    Message = "Success",
                    Data = new Dictionary<string, object> { { "result", result } },
                    ResponseTime = DateTime.UtcNow
                };
                
                Console.WriteLine($"✅ Processed request {request.RequestId} successfully");
            }
            else
            {
                response = new ResponseMessage
                {
                    RequestId = request.RequestId,
                    Success = false,
                    Message = $"Unknown operation: {request.Operation}",
                    Data = new Dictionary<string, object>(),
                    ResponseTime = DateTime.UtcNow
                };
                
                Console.WriteLine($"❌ Unknown operation: {request.Operation}");
            }

            // Send response back
            await SendResponseAsync(request.ReplyTo, response);
        }
        catch (Exception ex)
        {
            Console.WriteLine($"❌ Error processing request: {ex.Message}");
            
            // Send error response if possible
            if (response != null)
            {
                response.Success = false;
                response.Message = ex.Message;
                response.ResponseTime = DateTime.UtcNow;
                
                var request = JsonConvert.DeserializeObject<RequestMessage>(consumeResult.Value);
                await SendResponseAsync(request.ReplyTo, response);
            }
        }
    }

    private async Task SendResponseAsync(string replyTopic, ResponseMessage response)
    {
        try
        {
            var responseJson = JsonConvert.SerializeObject(response);
            var message = new Message<string, string>
            {
                Key = response.RequestId,
                Value = responseJson,
                Headers = new Headers
                {
                    { "RequestId", System.Text.Encoding.UTF8.GetBytes(response.RequestId) },
                    { "Success", System.Text.Encoding.UTF8.GetBytes(response.Success.ToString()) }
                }
            };

            await _producer.ProduceAsync(replyTopic, message);
            Console.WriteLine($"📤 Sent response for request {response.RequestId} to topic: {replyTopic}");
        }
        catch (Exception ex)
        {
            Console.WriteLine($"❌ Error sending response: {ex.Message}");
        }
    }

    public void Stop()
    {
        _cancellationTokenSource?.Cancel();
    }

    public void Dispose()
    {
        Stop();
        _serverTask?.Wait(TimeSpan.FromSeconds(5));
        _consumer?.Close();
        _consumer?.Dispose();
        _producer?.Dispose();
        _cancellationTokenSource?.Dispose();
    }
}

// ตัวอย่างการใช้งาน
class Program
{
    private const string BOOTSTRAP_SERVERS = "localhost:9092";
    private const string REQUEST_TOPIC = "user-service-requests";

    static async Task Main(string[] args)
    {
        Console.WriteLine("🚀 Kafka Request/Reply Pattern Example");
        Console.WriteLine("Choose mode:");
        Console.WriteLine("1. Server (รับ requests)");
        Console.WriteLine("2. Client (ส่ง requests)");
        Console.WriteLine("3. Demo (รัน server และ client พร้อมกัน)");
        
        var choice = Console.ReadLine();
        
        switch (choice)
        {
            case "1":
                await RunServerAsync();
                break;
            case "2":
                await RunClientAsync();
                break;
            case "3":
                await RunDemoAsync();
                break;
            default:
                Console.WriteLine("Invalid option!");
                break;
        }
    }

    static async Task RunServerAsync()
    {
        using var server = new KafkaRequestReplyServer(BOOTSTRAP_SERVERS, "user-service-group");
        
        // Register handlers
        server.RegisterHandler<UserInfoRequest, UserInfoResponse>("GetUserInfo", async (request) =>
        {
            // จำลองการดึงข้อมูล user จากฐานข้อมูล
            await Task.Delay(500); // จำลอง database query
            
            return new UserInfoResponse
            {
                UserId = request.UserId,
                Name = $"User {request.UserId}",
                Email = $"user{request.UserId}@example.com",
                LastLogin = DateTime.UtcNow.AddDays(-new Random().Next(1, 30))
            };
        });
        
        server.RegisterHandler<OrderCalculationRequest, OrderCalculationResponse>("CalculateOrder", async (request) =>
        {
            // จำลองการคำนวณราคา order
            await Task.Delay(1000); // จำลอง complex calculation
            
            var subtotal = request.Items.Sum(i => i.Quantity * i.UnitPrice);
            var discount = string.IsNullOrEmpty(request.CouponCode) ? 0 : subtotal * 0.1m; // 10% discount
            var tax = (subtotal - discount) * 0.07m; // 7% tax
            var total = subtotal - discount + tax;
            
            return new OrderCalculationResponse
            {
                Subtotal = subtotal,
                Discount = discount,
                Tax = tax,
                Total = total
            };
        });

        var cancellationTokenSource = new CancellationTokenSource();
        Console.CancelKeyPress += (_, e) =>
        {
            e.Cancel = true;
            cancellationTokenSource.Cancel();
        };

        try
        {
            await server.StartAsync(REQUEST_TOPIC);
        }
        catch (OperationCanceledException)
        {
            Console.WriteLine("Server stopped.");
        }
    }

    static async Task RunClientAsync()
    {
        using var client = new KafkaRequestReplyClient(BOOTSTRAP_SERVERS);
        
        try
        {
            Console.WriteLine("Testing Request/Reply...\n");

            // Test 1: Get User Info
            Console.WriteLine("🔍 Testing GetUserInfo...");
            var userRequest = new UserInfoRequest { UserId = 12345 };
            var userResponse = await client.SendRequestAsync<UserInfoResponse>(
                REQUEST_TOPIC, "GetUserInfo", userRequest, TimeSpan.FromSeconds(10));
            
            Console.WriteLine($"✅ User Info: {userResponse.Name} ({userResponse.Email})");
            Console.WriteLine($"   Last Login: {userResponse.LastLogin:yyyy-MM-dd HH:mm}\n");

            // Test 2: Calculate Order
            Console.WriteLine("💰 Testing CalculateOrder...");
            var orderRequest = new OrderCalculationRequest
            {
                Items = new List<OrderItem>
                {
                    new() { ProductId = "P001", Quantity = 2, UnitPrice = 29.99m },
                    new() { ProductId = "P002", Quantity = 1, UnitPrice = 15.50m },
                    new() { ProductId = "P003", Quantity = 3, UnitPrice = 8.99m }
                },
                CouponCode = "SAVE10"
            };

            var orderResponse = await client.SendRequestAsync<OrderCalculationResponse>(
                REQUEST_TOPIC, "CalculateOrder", orderRequest, TimeSpan.FromSeconds(15));

            Console.WriteLine($"✅ Order Calculation:");
            Console.WriteLine($"   Subtotal: ${orderResponse.Subtotal:F2}");
            Console.WriteLine($"   Discount: ${orderResponse.Discount:F2}");
            Console.WriteLine($"   Tax: ${orderResponse.Tax:F2}");
            Console.WriteLine($"   Total: ${orderResponse.Total:F2}\n");

            // Test 3: Error case
            Console.WriteLine("❌ Testing Unknown Operation...");
            try
            {
                await client.SendRequestAsync<object>(REQUEST_TOPIC, "UnknownOperation", new { }, TimeSpan.FromSeconds(5));
            }
            catch (Exception ex)
            {
                Console.WriteLine($"Expected error: {ex.Message}\n");
            }

            Console.WriteLine("🎉 All tests completed!");
        }
        catch (Exception ex)
        {
            Console.WriteLine($"❌ Error: {ex.Message}");
        }

        Console.WriteLine("Press any key to exit...");
        Console.ReadKey();
    }

    static async Task RunDemoAsync()
    {
        Console.WriteLine("🎭 Running Server and Client Demo\n");
        
        // Start server
        var server = new KafkaRequestReplyServer(BOOTSTRAP_SERVERS, "demo-service-group");
        
        server.RegisterHandler<UserInfoRequest, UserInfoResponse>("GetUserInfo", async (request) =>
        {
            await Task.Delay(200);
            return new UserInfoResponse
            {
                UserId = request.UserId,
                Name = $"Demo User {request.UserId}",
                Email = $"demo{request.UserId}@example.com",
                LastLogin = DateTime.UtcNow
            };
        });

        var serverTask = Task.Run(async () =>
        {
            try
            {
                await server.StartAsync(REQUEST_TOPIC);
            }
            catch (OperationCanceledException)
            {
                // Expected
            }
        });

        // Wait for server to start
        await Task.Delay(3000);

        // Start client
        using var client = new KafkaRequestReplyClient(BOOTSTRAP_SERVERS);

        var clientTask = Task.Run(async () =>
        {
            for (int i = 1; i <= 5; i++)
            {
                try
                {
                    var request = new UserInfoRequest { UserId = i };
                    var response = await client.SendRequestAsync<UserInfoResponse>(
                        REQUEST_TOPIC, "GetUserInfo", request, TimeSpan.FromSeconds(5));
                    
                    Console.WriteLine($"Demo {i}: Got user {response.Name}");
                    await Task.Delay(2000);
                }
                catch (Exception ex)
                {
                    Console.WriteLine($"Demo {i} failed: {ex.Message}");
                }
            }
        });

        await clientTask;
        server.Stop();
        
        Console.WriteLine("\n🎉 Demo completed!");
        Console.WriteLine("Press any key to exit...");
        Console.ReadKey();
        
        server.Dispose();
    }
}
```
