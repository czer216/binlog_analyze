/**
* @Author: C33
* @Date: 2024/4/3 3:54 PM
* @Description: 描述
**/
package binlog_tailer

import (
	"context"
	"sync"

	"github.com/go-mysql-org/go-mysql/canal"
	"github.com/go-mysql-org/go-mysql/mysql"
	_ "github.com/go-sql-driver/mysql"
)

type HandleBinlogInterface interface {
	StartReadBinlogWork()
	StopReadBinlogWork()
	GetCtx() context.Context
	GetInsertBinlog() chan RowInsertInfo
	GetUpdateBinlog() chan RowUpdateInfo
	GetDeleteBinlog() chan RowDeleteInfo
	GetRollBackBinlog() chan RollBackInfo
	GetStopSyncInfo() (gtid string)
}

type MyEventHandler struct {
	insertSqls   chan RowInsertInfo
	updateSqls   chan RowUpdateInfo
	deleteSqls   chan RowDeleteInfo
	rollBackSqls chan RollBackInfo
	action       string
	canal        *canal.Canal
	stopTime     uint32
	stopGtid     string
	stopPos      mysql.Position
	isDoneCtx    context.Context
	cancel       context.CancelFunc
	config       *Config
	m            sync.Mutex
	minimalMode  bool //最小匹配
}

func NewHandleBinlog(newConfig *Config) HandleBinlogInterface {
	handleBinlog := MyEventHandler{}
	handleBinlog.config = newConfig
	handleBinlog.stopTime = newConfig.StopTime
	handleBinlog.config.MariadbVersion = Mariadb10318
	return &handleBinlog
}

func (m *MyEventHandler) NewConnCanalHandleBinlog() {
	cfg := canal.NewDefaultConfig()
	cfg.Password = m.config.Password
	cfg.Addr = m.config.Address
	cfg.User = m.config.User
	cfg.Flavor = mysql.MariaDBFlavor
	cfg.Dump.ExecutionPath = ""

	c, err := canal.NewCanal(cfg)
	if err != nil {
		ErrorLogger.Println("%v", err)
		return
	}

	c.SetEventHandler(m)
	m.canal = c
	if m.config.Type == Position {
		// 基于文件pos
		err = c.RunFrom(m.config.Position)
		if err != nil {
			ErrorLogger.Println("%v", err)
			return
		}
	}
	set, err := mysql.ParseGTIDSet(mysql.MariaDBFlavor, m.config.GTID)
	if err != nil {
		ErrorLogger.Println("%v", err)
		return
	}
	// 基于位点
	err = c.StartFromGTID(set)
	if err != nil {
		ErrorLogger.Println("%v", err)
		return
	}
}

func (m *MyEventHandler) GetCtx() context.Context {
	return m.isDoneCtx
}

func (m *MyEventHandler) StartReadBinlogWork() {
	m.insertSqls = make(chan RowInsertInfo, 0)
	m.updateSqls = make(chan RowUpdateInfo, 0)
	m.deleteSqls = make(chan RowDeleteInfo, 0)
	m.rollBackSqls = make(chan RollBackInfo, 0)
	ctx, cancel := context.WithCancel(context.Background())
	m.isDoneCtx = ctx
	m.cancel = cancel
	go m.NewConnCanalHandleBinlog()
}

// StopReadBinlogWork 停止binlog_dump任务
func (m *MyEventHandler) StopReadBinlogWork() {
	m.m.Lock()
	defer m.m.Unlock()
	if m.canal != nil {
		switch m.config.Type {
		case Position:
			m.stopPos = m.canal.SyncedPosition()
		case GTID:
			m.stopGtid = m.canal.SyncedGTIDSet().String()
		}
		m.canal.Close()
		m.canal = nil
		m.cancel()
		close(m.insertSqls)
		close(m.updateSqls)
		close(m.deleteSqls)
		close(m.rollBackSqls)

	}
}

// GetInsertBinlog 获取insert内容
func (m *MyEventHandler) GetInsertBinlog() chan RowInsertInfo {
	m.action = Insert
	return m.insertSqls
}

// GetUpdateBinlog 获取update内容
func (m *MyEventHandler) GetUpdateBinlog() chan RowUpdateInfo {
	m.action = Update
	return m.updateSqls
}

// GetDeleteBinlog 获取delete内容
func (m *MyEventHandler) GetDeleteBinlog() chan RowDeleteInfo {
	m.action = Delete
	return m.deleteSqls
}

// GetRollBackBinlog 获取回滚内容
func (m *MyEventHandler) GetRollBackBinlog() chan RollBackInfo {
	m.action = RollBack
	return m.rollBackSqls
}

// GetStopSyncInfo 获取stop 信息
func (m *MyEventHandler) GetStopSyncInfo() (info string) {
	switch m.config.Type {
	case Position:
		return m.stopPos.String()
	case GTID:
		return m.stopGtid
	}
	return
}
