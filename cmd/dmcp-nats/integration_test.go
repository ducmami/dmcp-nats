package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"testing"
	"time"

	"github.com/ducmami/dmcp-nats/internal/audit"
	nctx "github.com/ducmami/dmcp-nats/internal/context"
	"github.com/ducmami/dmcp-nats/internal/connection"
	"github.com/ducmami/dmcp-nats/internal/policy"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

const testNATSURL = "nats://127.0.0.1:4222"

func setupDeps(t *testing.T) (*connection.Manager, *nctx.Manager, *policy.Engine, *audit.Logger) {
	t.Helper()

	nc, err := nats.Connect(testNATSURL)
	if err != nil {
		t.Skipf("NATS not available at %s: %v", testNATSURL, err)
	}
	nc.Close()

	dir := t.TempDir()
	store, err := nctx.NewStore(dir)
	if err != nil {
		t.Fatalf("Failed to create store: %v", err)
	}

	ctxMgr := nctx.NewManager(store)
	err = ctxMgr.Save(&nctx.NatsContext{
		Name:       "test",
		URL:        testNATSURL,
		SafetyMode: "permissive",
	})
	if err != nil {
		t.Fatalf("Failed to save context: %v", err)
	}
	ctxMgr.SetActive("test")

	connMgr := connection.NewManager(ctxMgr)
	t.Cleanup(func() { connMgr.Close() })

	policyEng := policy.NewEngine()
	policyEng.SetContextPolicy("test", &policy.ContextPolicy{
		SafetyMode:       policy.SafetyModePermissive,
		AllowWrite:       true,
		AllowDestructive: true,
	})

	auditDir := t.TempDir()
	auditLog, err := audit.NewLogger(auditDir)
	if err != nil {
		t.Fatalf("Failed to create audit logger: %v", err)
	}
	t.Cleanup(func() { auditLog.Close() })

	return connMgr, ctxMgr, policyEng, auditLog
}

func TestContextConnectivity(t *testing.T) {
	connMgr, _, _, _ := setupDeps(t)

	result, err := connMgr.TestConnection("test")
	if err != nil {
		t.Fatalf("TestConnection failed: %v", err)
	}

	t.Logf("Context validation: %+v", toJSON(result))

	if !result.Connected {
		t.Fatal("Expected connected=true")
	}
	if result.ServerName == "" {
		t.Log("Warning: server name is empty (may be normal for single server)")
	}
	t.Logf("Server: %s v%s, cluster=%s, jetstream=%v",
		result.ServerName, result.ServerVersion, result.ClusterName, result.JetStream)
}

func TestAccountInfo(t *testing.T) {
	connMgr, _, _, _ := setupDeps(t)

	info, err := connMgr.GetAccountInfo("test")
	if err != nil {
		t.Fatalf("GetAccountInfo failed: %v", err)
	}

	t.Logf("Account info: %s", toJSON(info))
}

func TestServerInfo(t *testing.T) {
	connMgr, _, _, _ := setupDeps(t)

	info, err := connMgr.GetServerInfo("test")
	if err != nil {
		t.Fatalf("GetServerInfo failed: %v", err)
	}

	t.Logf("Server info: %s", toJSON(info))
}

func TestJetStreamCRUD(t *testing.T) {
	connMgr, _, _, _ := setupDeps(t)
	ctx := context.Background()

	js, err := connMgr.GetJetStream("test")
	if err != nil {
		t.Fatalf("GetJetStream failed: %v", err)
	}

	streamName := fmt.Sprintf("TEST_STREAM_%d", time.Now().UnixMilli())

	t.Run("CreateStream", func(t *testing.T) {
		stream, err := js.CreateStream(ctx, jetstream.StreamConfig{
			Name:      streamName,
			Subjects:  []string{streamName + ".>"},
			Storage:   jetstream.MemoryStorage,
			Retention: jetstream.LimitsPolicy,
			Replicas:  1,
			MaxAge:    5 * time.Minute,
		})
		if err != nil {
			t.Fatalf("CreateStream failed: %v", err)
		}
		info, _ := stream.Info(ctx)
		t.Logf("Created stream: %s, msgs=%d", info.Config.Name, info.State.Msgs)
	})

	t.Run("ListStreams", func(t *testing.T) {
		count := 0
		lister := js.ListStreams(ctx)
		for si := range lister.Info() {
			count++
			t.Logf("  Stream: %s (msgs=%d, bytes=%d, consumers=%d)",
				si.Config.Name, si.State.Msgs, si.State.Bytes, si.State.Consumers)
		}
		if lister.Err() != nil {
			t.Fatalf("ListStreams error: %v", lister.Err())
		}
		t.Logf("Total streams: %d", count)
		if count == 0 {
			t.Fatal("Expected at least 1 stream")
		}
	})

	t.Run("PublishMessages", func(t *testing.T) {
		nc, _ := connMgr.GetConn("test")
		for i := 0; i < 5; i++ {
			msg := fmt.Sprintf(`{"id":%d,"data":"test message %d"}`, i, i)
			err := nc.Publish(streamName+".events", []byte(msg))
			if err != nil {
				t.Fatalf("Publish failed: %v", err)
			}
		}
		nc.Flush()
		t.Log("Published 5 messages")
	})

	t.Run("StreamInfo", func(t *testing.T) {
		stream, err := js.Stream(ctx, streamName)
		if err != nil {
			t.Fatalf("Stream lookup failed: %v", err)
		}
		info, err := stream.Info(ctx)
		if err != nil {
			t.Fatalf("Stream info failed: %v", err)
		}
		t.Logf("Stream %s: msgs=%d, bytes=%d, first=%d, last=%d",
			info.Config.Name, info.State.Msgs, info.State.Bytes,
			info.State.FirstSeq, info.State.LastSeq)
		if info.State.Msgs != 5 {
			t.Fatalf("Expected 5 messages, got %d", info.State.Msgs)
		}
	})

	t.Run("CreateConsumer", func(t *testing.T) {
		stream, _ := js.Stream(ctx, streamName)
		consumer, err := stream.CreateConsumer(ctx, jetstream.ConsumerConfig{
			Name:          "test-consumer",
			Durable:       "test-consumer",
			AckPolicy:     jetstream.AckExplicitPolicy,
			DeliverPolicy: jetstream.DeliverAllPolicy,
		})
		if err != nil {
			t.Fatalf("CreateConsumer failed: %v", err)
		}
		info, _ := consumer.Info(ctx)
		t.Logf("Consumer %s: pending=%d, delivered=%d/%d",
			info.Name, info.NumPending, info.Delivered.Consumer, info.Delivered.Stream)
	})

	t.Run("FetchMessages", func(t *testing.T) {
		stream, _ := js.Stream(ctx, streamName)
		consumer, _ := stream.Consumer(ctx, "test-consumer")
		msgs, err := consumer.Fetch(3)
		if err != nil {
			t.Fatalf("Fetch failed: %v", err)
		}
		count := 0
		for msg := range msgs.Messages() {
			count++
			t.Logf("  Msg %d: subject=%s data=%s", count, msg.Subject(), string(msg.Data()))
			msg.Ack()
		}
		t.Logf("Fetched %d messages", count)
		if count != 3 {
			t.Fatalf("Expected 3 messages, got %d", count)
		}
	})

	t.Run("ConsumerLag", func(t *testing.T) {
		stream, _ := js.Stream(ctx, streamName)
		consumer, _ := stream.Consumer(ctx, "test-consumer")
		ci, _ := consumer.Info(ctx)
		si, _ := stream.Info(ctx)
		t.Logf("Consumer lag: pending=%d, ack_pending=%d, stream_msgs=%d",
			ci.NumPending, ci.NumAckPending, si.State.Msgs)
	})

	t.Run("Cleanup", func(t *testing.T) {
		err := js.DeleteStream(ctx, streamName)
		if err != nil {
			t.Logf("Warning: DeleteStream failed: %v", err)
		} else {
			t.Logf("Deleted stream %s", streamName)
		}
	})
}

func TestKVOperations(t *testing.T) {
	connMgr, _, _, _ := setupDeps(t)
	ctx := context.Background()

	js, err := connMgr.GetJetStream("test")
	if err != nil {
		t.Fatalf("GetJetStream failed: %v", err)
	}

	bucketName := fmt.Sprintf("TEST_KV_%d", time.Now().UnixMilli())

	t.Run("CreateBucket", func(t *testing.T) {
		kv, err := js.CreateKeyValue(ctx, jetstream.KeyValueConfig{
			Bucket:  bucketName,
			History: 5,
			TTL:     5 * time.Minute,
		})
		if err != nil {
			t.Fatalf("CreateKeyValue failed: %v", err)
		}
		status, _ := kv.Status(ctx)
		t.Logf("Created KV bucket: %s, values=%d", status.Bucket(), status.Values())
	})

	t.Run("PutAndGet", func(t *testing.T) {
		kv, err := connMgr.GetKV("test", bucketName)
		if err != nil {
			t.Fatalf("GetKV failed: %v", err)
		}

		rev, err := kv.Put(ctx, "config.app.name", []byte("dmcp-nats-test"))
		if err != nil {
			t.Fatalf("Put failed: %v", err)
		}
		t.Logf("Put key 'config.app.name' revision=%d", rev)

		entry, err := kv.Get(ctx, "config.app.name")
		if err != nil {
			t.Fatalf("Get failed: %v", err)
		}
		t.Logf("Get key: value=%s revision=%d created=%s",
			string(entry.Value()), entry.Revision(), entry.Created())

		rev2, err := kv.Put(ctx, "config.app.name", []byte("dmcp-nats-v2"))
		if err != nil {
			t.Fatalf("Put v2 failed: %v", err)
		}
		t.Logf("Updated to v2 revision=%d", rev2)
	})

	t.Run("History", func(t *testing.T) {
		kv, _ := connMgr.GetKV("test", bucketName)
		history, err := kv.History(ctx, "config.app.name")
		if err != nil {
			t.Fatalf("History failed: %v", err)
		}
		t.Logf("History for 'config.app.name': %d entries", len(history))
		for _, e := range history {
			t.Logf("  rev=%d op=%s value=%s created=%s",
				e.Revision(), e.Operation(), string(e.Value()), e.Created())
		}
		if len(history) < 2 {
			t.Fatalf("Expected at least 2 history entries, got %d", len(history))
		}
	})

	t.Run("ListKeys", func(t *testing.T) {
		kv, _ := connMgr.GetKV("test", bucketName)
		kv.Put(ctx, "config.app.version", []byte("1.0"))
		kv.Put(ctx, "config.db.host", []byte("localhost"))

		keys, err := kv.Keys(ctx)
		if err != nil {
			t.Fatalf("Keys failed: %v", err)
		}
		t.Logf("Keys in bucket: %v", keys)
		if len(keys) < 3 {
			t.Fatalf("Expected at least 3 keys, got %d", len(keys))
		}
	})

	t.Run("Cleanup", func(t *testing.T) {
		err := js.DeleteKeyValue(ctx, bucketName)
		if err != nil {
			t.Logf("Warning: DeleteKeyValue failed: %v", err)
		} else {
			t.Logf("Deleted KV bucket %s", bucketName)
		}
	})
}

func TestPubSub(t *testing.T) {
	connMgr, _, _, _ := setupDeps(t)

	nc, err := connMgr.GetConn("test")
	if err != nil {
		t.Fatalf("GetConn failed: %v", err)
	}

	subject := fmt.Sprintf("test.pubsub.%d", time.Now().UnixMilli())

	t.Run("SubscribeAndPublish", func(t *testing.T) {
		received := make(chan *nats.Msg, 10)
		sub, err := nc.ChanSubscribe(subject, received)
		if err != nil {
			t.Fatalf("Subscribe failed: %v", err)
		}
		defer sub.Unsubscribe()

		for i := 0; i < 3; i++ {
			err := nc.Publish(subject, []byte(fmt.Sprintf("msg-%d", i)))
			if err != nil {
				t.Fatalf("Publish failed: %v", err)
			}
		}
		nc.Flush()

		count := 0
		timer := time.NewTimer(2 * time.Second)
		for count < 3 {
			select {
			case msg := <-received:
				count++
				t.Logf("  Received: subject=%s data=%s", msg.Subject, string(msg.Data))
			case <-timer.C:
				t.Fatalf("Timeout waiting for messages, got %d/3", count)
			}
		}
		t.Logf("Received all %d messages", count)
	})

	t.Run("RequestReply", func(t *testing.T) {
		reqSubject := fmt.Sprintf("test.reqreply.%d", time.Now().UnixMilli())
		sub, err := nc.Subscribe(reqSubject, func(msg *nats.Msg) {
			msg.Respond([]byte("pong: " + string(msg.Data)))
		})
		if err != nil {
			t.Fatalf("Subscribe failed: %v", err)
		}
		defer sub.Unsubscribe()
		nc.Flush()

		start := time.Now()
		reply, err := nc.Request(reqSubject, []byte("ping"), 2*time.Second)
		rtt := time.Since(start)
		if err != nil {
			t.Fatalf("Request failed: %v", err)
		}
		t.Logf("Request/Reply: sent=ping reply=%s rtt=%s", string(reply.Data), rtt)
	})
}

func TestObjectStore(t *testing.T) {
	connMgr, _, _, _ := setupDeps(t)
	ctx := context.Background()

	js, err := connMgr.GetJetStream("test")
	if err != nil {
		t.Fatalf("GetJetStream failed: %v", err)
	}

	bucketName := fmt.Sprintf("TEST_OBJ_%d", time.Now().UnixMilli())

	t.Run("CreateAndUse", func(t *testing.T) {
		obs, err := js.CreateObjectStore(ctx, jetstream.ObjectStoreConfig{
			Bucket:  bucketName,
			Storage: jetstream.MemoryStorage,
		})
		if err != nil {
			t.Fatalf("CreateObjectStore failed: %v", err)
		}

		_, err = obs.PutBytes(ctx, "test-file.txt", []byte("Hello from dmcp-nats integration test!"))
		if err != nil {
			t.Fatalf("PutBytes failed: %v", err)
		}
		t.Log("Put object: test-file.txt")

		info, err := obs.GetInfo(ctx, "test-file.txt")
		if err != nil {
			t.Fatalf("GetInfo failed: %v", err)
		}
		t.Logf("Object info: name=%s size=%d chunks=%d digest=%s",
			info.Name, info.Size, info.Chunks, info.Digest)

		status, _ := obs.Status(ctx)
		t.Logf("Bucket status: bucket=%s size=%d sealed=%v", status.Bucket(), status.Size(), status.Sealed())
	})

	t.Run("Cleanup", func(t *testing.T) {
		err := js.DeleteObjectStore(ctx, bucketName)
		if err != nil {
			t.Logf("Warning: DeleteObjectStore failed: %v", err)
		} else {
			t.Logf("Deleted object store %s", bucketName)
		}
	})
}

func TestMicroServices(t *testing.T) {
	connMgr, _, _, _ := setupDeps(t)

	nc, err := connMgr.GetConn("test")
	if err != nil {
		t.Fatalf("GetConn failed: %v", err)
	}

	t.Run("DiscoverServices", func(t *testing.T) {
		inbox := nc.NewRespInbox()
		ch := make(chan *nats.Msg, 16)
		sub, err := nc.ChanSubscribe(inbox, ch)
		if err != nil {
			t.Fatalf("Subscribe failed: %v", err)
		}
		defer sub.Unsubscribe()

		nc.PublishRequest("$SRV.INFO", inbox, nil)

		timer := time.NewTimer(2 * time.Second)
		count := 0
		for {
			select {
			case msg := <-ch:
				count++
				t.Logf("  Service discovered: %s", string(msg.Data[:min(len(msg.Data), 200)]))
			case <-timer.C:
				t.Logf("Service discovery complete: %d services found", count)
				return
			}
		}
	})
}

func TestBenchmarkQuick(t *testing.T) {
	connMgr, _, _, _ := setupDeps(t)

	nc, err := connMgr.GetConn("test")
	if err != nil {
		t.Fatalf("GetConn failed: %v", err)
	}

	subject := fmt.Sprintf("bench.%d", time.Now().UnixMilli())
	msgCount := 1000
	payload := make([]byte, 128)

	sub, err := nc.Subscribe(subject, func(msg *nats.Msg) {})
	if err != nil {
		t.Fatalf("Subscribe failed: %v", err)
	}
	defer sub.Unsubscribe()
	nc.Flush()

	start := time.Now()
	for i := 0; i < msgCount; i++ {
		nc.Publish(subject, payload)
	}
	nc.Flush()
	dur := time.Since(start)

	throughput := float64(msgCount) / dur.Seconds()
	mbps := float64(msgCount*128) / dur.Seconds() / 1024 / 1024

	t.Logf("Benchmark: %d msgs in %s (%.0f msg/s, %.2f MB/s)", msgCount, dur, throughput, mbps)
}

func TestEndToEnd(t *testing.T) {
	connMgr, ctxMgr, _, _ := setupDeps(t)

	t.Run("ContextOperations", func(t *testing.T) {
		contexts, err := ctxMgr.List()
		if err != nil {
			t.Fatalf("List failed: %v", err)
		}
		t.Logf("Contexts: %d", len(contexts))
		for _, c := range contexts {
			t.Logf("  %s -> %s", c.Name, c.URL)
		}

		active, err := ctxMgr.GetActive()
		if err != nil {
			t.Fatalf("GetActive failed: %v", err)
		}
		t.Logf("Active context: %s", active)
	})

	t.Run("FullInventory", func(t *testing.T) {
		ctx := context.Background()
		js, err := connMgr.GetJetStream("test")
		if err != nil {
			t.Fatalf("GetJetStream failed: %v", err)
		}

		streamCount := 0
		sl := js.ListStreams(ctx)
		for si := range sl.Info() {
			streamCount++
			t.Logf("  Stream: %-30s msgs=%-8d bytes=%-10d consumers=%d",
				si.Config.Name, si.State.Msgs, si.State.Bytes, si.State.Consumers)
		}
		t.Logf("Total streams: %d", streamCount)

		kvCount := 0
		kvl := js.KeyValueStores(ctx)
		for status := range kvl.Status() {
			kvCount++
			t.Logf("  KV: %-30s values=%-8d bytes=%d",
				status.Bucket(), status.Values(), status.Bytes())
		}
		t.Logf("Total KV buckets: %d", kvCount)

		objCount := 0
		ol := js.ObjectStores(ctx)
		for status := range ol.Status() {
			objCount++
			t.Logf("  ObjStore: %-30s size=%d sealed=%v",
				status.Bucket(), status.Size(), status.Sealed())
		}
		t.Logf("Total object stores: %d", objCount)

		serverInfo, _ := connMgr.GetServerInfo("test")
		accountInfo, _ := connMgr.GetAccountInfo("test")
		t.Logf("Server: %s", toJSON(serverInfo))
		t.Logf("Account: %s", toJSON(accountInfo))
	})
}

func toJSON(v any) string {
	data, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return fmt.Sprintf("error: %v", err)
	}
	return string(data)
}

func init() {
	log.SetOutput(os.Stderr)
}
