package config

import (
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"os"
	"time"
)

type Config struct {
	ID            uint64            // 当前节点的 ID
	Peers         map[uint64]string // 所有节点的 ID -> Raft 通信地址映射
	GRPCPeers     map[uint64]string // 所有节点的 ID -> gRPC 客户端 API 地址映射
	TickInterval  time.Duration     // Raft 的 Tick 间隔 (每隔这个时间就触发一次 Tick)
	ElectionTick  int               // 选举超时的 Tick 数量 (如果超过这个数量还没收到心跳，就发起选举)
	HeartbeatTick int               // 心跳间隔的 Tick 数量 (每隔这个数量就发一次心跳)

	WALPath      string // WAL 文件路径
	SnapshotPath string // 快照文件路径
	BackendPath  string // 后端存储路径(bbolt 数据库文件路径)

	ListenAddr string // Raft 节点监听的地址
	GRPCPort   string // gRPC API 监听的端口

	Join bool

	CertFile string // TLS 证书文件路径
	KeyFile  string // TLS 私钥文件路径
	CAFile   string // TLS CA 文件路径
}

func Default(id uint64, peers map[uint64]string, grpcPeers map[uint64]string) Config {
	return Config{
		ID:            id,
		Peers:         peers,
		GRPCPeers:     grpcPeers,
		TickInterval:  100 * time.Millisecond,
		ElectionTick:  10,
		HeartbeatTick: 1,

		WALPath:      fmt.Sprintf("./data/wal/%d/", id),
		SnapshotPath: fmt.Sprintf("./data/snap/%d/", id),
		BackendPath:  fmt.Sprintf("./data/backend/%d/", id),

		// 三个初始节点的证书和密钥都相同，便于测试
		// 实际部署时应为每个节点生成不同的证书
		CertFile: "./certs/node1.crt",
		KeyFile:  "./certs/node1.key",
		CAFile:   "./certs/ca.crt",
	}
}

// LoadTLSConfig 加载 TLS 配置，支持双向认证（mTLS）。
// 三个路径都为空时返回 (nil, nil)，表示不启用 TLS（单元测试和本地调试用）；
// 只设置其中一部分则视为配置错误，避免静默退化成明文连接。
func LoadTLSConfig(certFile, keyFile, caFile string) (*tls.Config, error) {
	if certFile == "" && keyFile == "" && caFile == "" {
		return nil, nil
	}
	if certFile == "" || keyFile == "" || caFile == "" {
		return nil, fmt.Errorf("cert file, key file and CA file must be set together")
	}

	// 1. 加载自己的证书和私钥
	cert, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return nil, fmt.Errorf("load key pair (%s, %s): %w", certFile, keyFile, err)
	}

	// 2. 加载 CA 根证书（用来验证对方的证书）
	caCert, err := os.ReadFile(caFile)
	if err != nil {
		return nil, fmt.Errorf("read CA file %s: %w", caFile, err)
	}
	caCertPool := x509.NewCertPool()
	if !caCertPool.AppendCertsFromPEM(caCert) {
		return nil, fmt.Errorf("no valid PEM certificate in %s", caFile)
	}

	// 3. 构造 TLS 配置，开启双向认证（mTLS）
	config := &tls.Config{
		Certificates: []tls.Certificate{cert},        // 出示自己的证书
		RootCAs:      caCertPool,                     // 作为客户端时验证服务端证书
		ClientCAs:    caCertPool,                     // 作为服务端时验证客户端证书（Go 不会回退到 RootCAs）
		ClientAuth:   tls.RequireAndVerifyClientCert, // 强制要求验证客户端证书
		MinVersion:   tls.VersionTLS12,               // 禁用已不安全的旧版 TLS
	}
	return config, nil
}
