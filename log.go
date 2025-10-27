package binlog_tailer

import (
	"fmt"
	"log"
	"os"
	"runtime"
)

var (
	InfoLogger  *log.Logger
	WarnLogger  *log.Logger
	ErrorLogger *log.Logger
	DebugLogger *log.Logger
)

func init() {
	InfoLogger = log.New(os.Stdout, "INFO: ", log.Ldate|log.Ltime)
	WarnLogger = log.New(os.Stdout, "WARN: ", log.Ldate|log.Ltime)
	ErrorLogger = log.New(os.Stderr, "ERROR: ", log.Ldate|log.Ltime)
	DebugLogger = log.New(os.Stdout, "DEBUG: ", log.Ldate|log.Ltime)
}

// 获取调用者的信息并格式化
func callerInfo() string {
	_, file, line, ok := runtime.Caller(2) // 2 表示调用栈层级
	if !ok {
		return ""
	}
	return fmt.Sprintf("%s:%d", file, line)
}

// Info 打印普通信息日志
func Info(message string) {
	InfoLogger.Println(callerInfo(), message)
}

// Infof 打印带格式化的普通信息日志
func Infof(format string, args ...interface{}) {
	InfoLogger.Printf(callerInfo()+" "+format, args...)
}

// Warn 打印警告日志
func Warn(message string) {
	WarnLogger.Println(callerInfo(), message)
}

// Warnf 打印带格式化的警告日志
func Warnf(format string, args ...interface{}) {
	WarnLogger.Printf(callerInfo()+" "+format, args...)
}

// Error 打印错误日志
func Error(message string) {
	ErrorLogger.Println(callerInfo(), message)
}

// Errorf 打印带格式化的错误日志
func Errorf(format string, args ...interface{}) {
	ErrorLogger.Printf(callerInfo()+" "+format, args...)
}

// Debug 打印调试日志
func Debug(message string) {
	DebugLogger.Println(callerInfo(), message)
}

// Debugf 打印带格式化的调试日志
func Debugf(format string, args ...interface{}) {
	DebugLogger.Printf(callerInfo()+" "+format, args...)
}
