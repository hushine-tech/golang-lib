package log

import (
	"context"
	"fmt"
	"os"
	"runtime/debug"
	"sync"
)

var (
	defaultLogger    Logger
	defaultKafkaProd *KafkaProducer
	defaultESProd    *esProducer
	once             sync.Once
	initErr          error
	globalMu         sync.RWMutex
)

func safeBackendCall(fn func()) {
	defer func() {
		if r := recover(); r != nil {
			fmt.Fprintf(os.Stderr, "[log] backend panic: %v\n%s\n", r, debug.Stack())
		}
	}()
	fn()
}

func InitLog(configPath string) error {
	once.Do(func() {
		cfg, err := LoadConfig(configPath)
		if err != nil {
			initErr = err
			return
		}
		initWithConfig(cfg)
	})
	return initErr
}

// InitLogWithConfig initializes logging from an in-memory Config struct.
// Prefer this when the config is loaded from YAML or assembled programmatically,
// rather than reading a JSON file via InitLog.
func InitLogWithConfig(cfg *Config) error {
	once.Do(func() {
		initWithConfig(cfg)
	})
	return initErr
}

func initWithConfig(cfg *Config) {
	if cfg == nil {
		initErr = fmt.Errorf("log config is nil")
		return
	}
	if err := cfg.Validate(); err != nil {
		initErr = err
		return
	}

	logger, err := NewLogger(cfg)
	if err != nil {
		initErr = err
		return
	}

	var kafkaProd *KafkaProducer
	if cfg.Kafka.Enabled {
		kafkaProd, err = NewKafkaProducer(cfg.Kafka)
		if err != nil {
			logger.Close()
			initErr = err
			return
		}
	}

	var esProd *esProducer
	if cfg.Elasticsearch.Enabled {
		esProd = newESProducer(cfg.Elasticsearch)
	}

	globalMu.Lock()
	defaultLogger = logger
	defaultKafkaProd = kafkaProd
	defaultESProd = esProd
	globalMu.Unlock()
}

func Close() error {
	globalMu.Lock()
	defer globalMu.Unlock()

	var err error
	if defaultKafkaProd != nil {
		if closeErr := defaultKafkaProd.Close(); closeErr != nil {
			err = closeErr
		}
		defaultKafkaProd = nil
	}
	if defaultESProd != nil {
		if closeErr := defaultESProd.Close(); closeErr != nil {
			err = closeErr
		}
		defaultESProd = nil
	}
	if defaultLogger != nil {
		if closeErr := defaultLogger.Close(); closeErr != nil && err == nil {
			err = closeErr
		}
		defaultLogger = nil
	}

	// Reset once so InitLog can be called again after Close.
	initErr = nil
	once = sync.Once{}

	return err
}

func Info(ctx context.Context, logType string, msg string) {
	sessionID := GetSessionID(ctx)
	entry := buildEntry(logType, msg, LevelInfo, sessionID)

	globalMu.RLock()
	logger := defaultLogger
	kafkaProd := defaultKafkaProd
	esProd := defaultESProd
	globalMu.RUnlock()

	if logger != nil {
		safeBackendCall(func() { logger.Info(ctx, logType, msg) })
	}
	if kafkaProd != nil {
		safeBackendCall(func() { kafkaProd.Send(ctx, logType, msg, LevelInfo) })
	}
	if esProd != nil {
		safeBackendCall(func() { esProd.send(entry) })
	}
}

func Debug(ctx context.Context, logType string, msg string) {
	globalMu.RLock()
	logger := defaultLogger
	kafkaProd := defaultKafkaProd
	globalMu.RUnlock()

	if logger != nil {
		safeBackendCall(func() { logger.Debug(ctx, logType, msg) })
	}
	if kafkaProd != nil {
		safeBackendCall(func() { kafkaProd.Send(ctx, logType, msg, LevelDebug) })
	}
}

func Warn(ctx context.Context, logType string, msg string) {
	globalMu.RLock()
	logger := defaultLogger
	kafkaProd := defaultKafkaProd
	globalMu.RUnlock()

	if logger != nil {
		safeBackendCall(func() { logger.Warn(ctx, logType, msg) })
	}
	if kafkaProd != nil {
		safeBackendCall(func() { kafkaProd.Send(ctx, logType, msg, LevelWarn) })
	}
}

func Error(ctx context.Context, logType string, msg string) {
	globalMu.RLock()
	logger := defaultLogger
	kafkaProd := defaultKafkaProd
	globalMu.RUnlock()

	if logger != nil {
		safeBackendCall(func() { logger.Error(ctx, logType, msg) })
	}
	if kafkaProd != nil {
		safeBackendCall(func() { kafkaProd.Send(ctx, logType, msg, LevelError) })
	}
}

func Fatal(ctx context.Context, logType string, msg string) {
	globalMu.RLock()
	logger := defaultLogger
	kafkaProd := defaultKafkaProd
	globalMu.RUnlock()

	if logger != nil {
		safeBackendCall(func() { logger.Fatal(ctx, logType, msg) })
	}
	if kafkaProd != nil {
		safeBackendCall(func() { kafkaProd.Send(ctx, logType, msg, LevelFatal) })
	}
}

func Access(ctx context.Context, access AccessLogEntry) {
	sessionID := GetSessionID(ctx)
	entry := buildAccessEntry(ctx, access, sessionID)

	globalMu.RLock()
	logger := defaultLogger
	kafkaProd := defaultKafkaProd
	esProd := defaultESProd
	globalMu.RUnlock()

	if logger != nil {
		safeBackendCall(func() { logger.Access(ctx, access) })
	}
	if kafkaProd != nil {
		safeBackendCall(func() { kafkaProd.SendAccess(ctx, access) })
	}
	if esProd != nil {
		safeBackendCall(func() { esProd.send(entry) })
	}
}

func ExtAPI(ctx context.Context, extAPI ExtAPILogEntry) {
	sessionID := GetSessionID(ctx)
	entry := buildExtAPIEntry(ctx, extAPI, sessionID)

	globalMu.RLock()
	logger := defaultLogger
	kafkaProd := defaultKafkaProd
	esProd := defaultESProd
	globalMu.RUnlock()

	if logger != nil {
		safeBackendCall(func() { logger.ExtAPI(ctx, extAPI) })
	}
	if kafkaProd != nil {
		safeBackendCall(func() { kafkaProd.SendExtAPI(ctx, extAPI) })
	}
	if esProd != nil {
		safeBackendCall(func() { esProd.send(entry) })
	}
}

func SQL(ctx context.Context, sqlLog SQLLogEntry) {
	sessionID := GetSessionID(ctx)
	entry := buildSQLEntry(ctx, sqlLog, sessionID)

	globalMu.RLock()
	logger := defaultLogger
	kafkaProd := defaultKafkaProd
	esProd := defaultESProd
	globalMu.RUnlock()

	if logger != nil {
		safeBackendCall(func() { logger.SQL(ctx, sqlLog) })
	}
	if kafkaProd != nil {
		safeBackendCall(func() { kafkaProd.SendSQL(ctx, sqlLog) })
	}
	if esProd != nil {
		safeBackendCall(func() { esProd.send(entry) })
	}
}

func WebSocket(ctx context.Context, ws WebSocketLogEntry) {
	sessionID := GetSessionID(ctx)
	entry := buildWebSocketEntry(ctx, ws, sessionID)

	globalMu.RLock()
	logger := defaultLogger
	kafkaProd := defaultKafkaProd
	esProd := defaultESProd
	globalMu.RUnlock()

	if logger != nil {
		safeBackendCall(func() { logger.WebSocket(ctx, ws) })
	}
	if kafkaProd != nil {
		safeBackendCall(func() { kafkaProd.SendWebSocket(ctx, ws) })
	}
	if esProd != nil {
		safeBackendCall(func() { esProd.send(entry) })
	}
}

func GRPCAccess(ctx context.Context, access GRPCAccessLogEntry) {
	sessionID := GetSessionID(ctx)
	entry := buildGRPCAccessEntry(ctx, access, sessionID)

	globalMu.RLock()
	logger := defaultLogger
	kafkaProd := defaultKafkaProd
	esProd := defaultESProd
	globalMu.RUnlock()

	if logger != nil {
		safeBackendCall(func() { logger.GRPCAccess(ctx, access) })
	}
	if kafkaProd != nil {
		safeBackendCall(func() { kafkaProd.SendGRPCAccess(ctx, access) })
	}
	if esProd != nil {
		safeBackendCall(func() { esProd.send(entry) })
	}
}

func GRPCExt(ctx context.Context, ext GRPCExtLogEntry) {
	sessionID := GetSessionID(ctx)
	entry := buildGRPCExtEntry(ctx, ext, sessionID)

	globalMu.RLock()
	logger := defaultLogger
	kafkaProd := defaultKafkaProd
	esProd := defaultESProd
	globalMu.RUnlock()

	if logger != nil {
		safeBackendCall(func() { logger.GRPCExt(ctx, ext) })
	}
	if kafkaProd != nil {
		safeBackendCall(func() { kafkaProd.SendGRPCExt(ctx, ext) })
	}
	if esProd != nil {
		safeBackendCall(func() { esProd.send(entry) })
	}
}

func KafkaSent(ctx context.Context, sent KafkaSentLogEntry) {
	sessionID := GetSessionID(ctx)
	entry := buildKafkaSentEntry(ctx, sent, sessionID)

	globalMu.RLock()
	logger := defaultLogger
	kafkaProd := defaultKafkaProd
	esProd := defaultESProd
	globalMu.RUnlock()

	if logger != nil {
		safeBackendCall(func() { logger.KafkaSent(ctx, sent) })
	}
	if kafkaProd != nil {
		safeBackendCall(func() { kafkaProd.SendKafkaSent(ctx, sent) })
	}
	if esProd != nil {
		safeBackendCall(func() { esProd.send(entry) })
	}
}

func KafkaRecv(ctx context.Context, recv KafkaRecvLogEntry) {
	sessionID := GetSessionID(ctx)
	entry := buildKafkaRecvEntry(ctx, recv, sessionID)

	globalMu.RLock()
	logger := defaultLogger
	kafkaProd := defaultKafkaProd
	esProd := defaultESProd
	globalMu.RUnlock()

	if logger != nil {
		safeBackendCall(func() { logger.KafkaRecv(ctx, recv) })
	}
	if kafkaProd != nil {
		safeBackendCall(func() { kafkaProd.SendKafkaRecv(ctx, recv) })
	}
	if esProd != nil {
		safeBackendCall(func() { esProd.send(entry) })
	}
}
