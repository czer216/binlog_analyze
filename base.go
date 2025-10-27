/**
* @Author: C33
* @Date: 2024/4/3 3:56 PM
* @Description: 描述
**/
package binlog_tailer

import (
	"github.com/go-mysql-org/go-mysql/canal"
	"github.com/go-mysql-org/go-mysql/mysql"
	"log"
	"os"
)

type Config struct {
	User           string
	Password       string
	Address        string
	GTID           string
	Position       mysql.Position
	Type           int
	StopTime       uint32
	StartTime      uint32
	TableNamesMap  map[string]int
	PkTrace        string
	MariadbVersion string
}

const (
	GTID = iota
	Position
)

const (
	Insert         = "insert"
	Update         = "update"
	Delete         = "delete"
	RollBack       = "rollback"
	InsertRollBack = "insert_rollback"
	UpdateRollBack = "update_rollback"
	DeleteRollBack = "delete_rollback"
)

const FailNotify = "Address:%v Binlog解析出现错误，请注意"

const digits10 = "0000000000111111111122222222223333333333444444444455555555556666666666777777777788888888889999999999"
const digits01 = "0123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789"

type RowInsertInfo struct {
	TableName    string
	DatabaseName string
	InsertSql    string
	CurrentGtid  string
	Timestamp    uint32
}

type RowDeleteInfo struct {
	TableName    string
	DatabaseName string
	DeleteSql    string
	CurrentGtid  string
	Timestamp    uint32
}

type RowUpdateInfo struct {
	TableName    string
	DatabaseName string
	UpdateSql    string
	CurrentGtid  string
	Timestamp    uint32
}

type RollBackInfo struct {
	TableName    string
	DatabaseName string
	RollBackSql  string
	CurrentGtid  string
	Timestamp    uint32
	RollType     string
}

var PkTraceMap map[string]func(e *canal.RowsEvent, sourceKey string) (pk bool)

const (
	Mariadb10122   = "10.1.22"
	Mariadb10318   = "10.3.18"
	MariadbDefault = "default" // mariadb默认版本
)

func init() {
	PkTraceMap = make(map[string]func(e *canal.RowsEvent, sourceKey string) (pk bool), 0)
	PkTraceMap[Mariadb10122] = pkValuesTraceBuildForm10122
	PkTraceMap[Mariadb10318] = pkValuesTraceBuild
	PkTraceMap[MariadbDefault] = pkValuesTraceBuild

	InfoLogger = log.New(os.Stdout, "INFO: ", log.Ldate|log.Ltime)
	WarnLogger = log.New(os.Stdout, "WARN: ", log.Ldate|log.Ltime)
	ErrorLogger = log.New(os.Stderr, "ERROR: ", log.Ldate|log.Ltime)
	DebugLogger = log.New(os.Stdout, "DEBUG: ", log.Ldate|log.Ltime)

}

const PRIMARY = "PRIMARY"
