/**
* @Author: C33
* @Date: 2024/4/3 4:07 PM
* @Description: 描述
**/
package binlog_tailer

import (
	"database/sql/driver"
	"fmt"
	"reflect"
	"strings"

	"github.com/go-mysql-org/go-mysql/canal"
	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"
	"github.com/go-mysql-org/go-mysql/schema"
	"github.com/shopspring/decimal"
)

func (m *MyEventHandler) OnRotate(header *replication.EventHeader, rotateEvent *replication.RotateEvent) error {
	return nil
}

func (m *MyEventHandler) OnDDL(header *replication.EventHeader, nextPos mysql.Position, queryEvent *replication.QueryEvent) error {
	return nil
}

func (m *MyEventHandler) OnRow(e *canal.RowsEvent) error {
	if m.config.Type == Position {
		if e.Header.Timestamp < m.config.StartTime {
			return nil
		}
	}
	if e.Header.Timestamp > m.stopTime {
		m.StopReadBinlogWork()
		InfoLogger.Println("done done done")
		return nil
	}
	if _, ok := m.config.TableNamesMap[e.Table.Name]; !ok && len(m.config.TableNamesMap) > 0 {
		//配置指定了表，但是这个表不在需要解析的表中
		return nil
	}
	// 是否需要进行pk追踪
	if m.config.PkTrace != "" {
		// 如果pkTraceBuild返回false，说明这个event不需要处理
		if !PkTraceMap[m.config.MariadbVersion](e, m.config.PkTrace) {
			return nil
		}
	}

	//log.Info("start dump binlog event from timestamp:%v", m.canal.SyncedTimestamp())
	switch e.Action {
	case Update:
		//生成update回滚sql和原始sql
		m.generateUpdateSql(e)
	case Insert:
		//生成insert原始sql
		m.generateInsertSql(e)
		//生成delete回滚sql
		m.generateDeleteSql(e)
	case Delete:
		m.generateDeleteSql(e)
		//生成insert回滚sql
		m.generateInsertSql(e)
	default:
		InfoLogger.Println("row event not supported")

	}
	return nil
}
func (m *MyEventHandler) OnXID(header *replication.EventHeader, nextPos mysql.Position) error {
	return nil
}
func (m *MyEventHandler) OnGTID(header *replication.EventHeader, gtid mysql.GTIDSet) error {
	return nil
}
func (m *MyEventHandler) OnPosSynced(header *replication.EventHeader, pos mysql.Position, set mysql.GTIDSet, force bool) error {
	return nil
}
func (m *MyEventHandler) String() string {
	return ""
}

func (m *MyEventHandler) OnTableChanged(header *replication.EventHeader, schema string, table string) error {
	return nil
}

func insertFormatRow(row []interface{}) string {
	var values []string
	for _, v := range row {
		if value, ok := v.([]uint8); ok {
			values = append(values, fmt.Sprintf("'%v'", string(value)))
			continue
		}
		values = append(values, fmt.Sprintf("'%v'", v))
	}
	return strings.Join(values, ",")
}
func deleteFormatRow(row []interface{}, columns []schema.TableColumn) string {
	var values string
	var condition string
	for index, v := range row {
		condition = fmt.Sprintf("%s='%v'", columns[index].Name, v)
		if value, ok := v.([]uint8); ok {
			condition = fmt.Sprintf("%s = '%s'", columns[index].Name, string(value))
		}
		if len(row) == 1 {
			values = condition + ";"
			continue
		}
		if index == len(row)-1 {
			values = values + condition + ";"
			continue
		}
		values = values + condition + " AND "
	}
	return values
}

func insert(e *canal.RowsEvent) (insertColumn string) {
	columns := e.Table.Columns
	insertColumn = ""
	for index, column := range columns {
		if index == 0 {
			insertColumn = column.Name
			continue
		}
		insertColumn = insertColumn + "," + column.Name
	}
	return
}

func updateFormatRow(row [][]interface{}, columns []schema.TableColumn) (setString string, conditionString string) {
	if len(row) != 2 {
		ErrorLogger.Println("update row len != 2")
		return
	}
	beforeData := row[0]
	afterData := row[1]
	var condition string
	var setValue string
	for index, before := range beforeData {
		condition = fmt.Sprintf("%s='%v'", columns[index].Name, before)
		if value, ok := before.([]uint8); ok {
			condition = fmt.Sprintf("%s = '%s'", columns[index].Name, string(value))
		}
		if len(beforeData) == 1 {
			conditionString = condition + ";"
			continue
		}
		if index == len(beforeData)-1 {
			conditionString = conditionString + condition + ";"
			continue
		}
		conditionString = conditionString + condition + " AND "
	}
	for index, after := range afterData {
		setValue = fmt.Sprintf("`%s`='%v'", columns[index].Name, after)
		if value, ok := after.([]uint8); ok {
			setValue = fmt.Sprintf("%s = '%s'", columns[index].Name, string(value))
		}
		if len(afterData) == 1 {
			setString = setValue
			continue
		}
		if index == len(afterData)-1 {
			setString = setString + setValue
			continue
		}
		setString = setString + setValue + ", "
	}
	return
}

func (m *MyEventHandler) deleteHandle(e *canal.RowsEvent) {
	for _, row := range e.Rows {
		sql := fmt.Sprintf("DELETE FROM %s WHERE %s", e.Table.Name, deleteFormatRow(row, e.Table.Columns))
		m.deleteSqls <- RowDeleteInfo{DatabaseName: e.Table.Schema, TableName: e.Table.Name, DeleteSql: sql, Timestamp: e.Header.Timestamp}
	}
}

// generateInsertSql 回滚delete，生成insert
func (m *MyEventHandler) generateInsertSql(e *canal.RowsEvent) {
	var columnNames []string
	var err error
	defer func() {
		if err != nil {
			//发送消息

		}
	}()
	c := "`%s`"
	template := "INSERT INTO `%s`.`%s`(%s) VALUES(%s)"
	for i, col := range e.Table.Columns {
		if i < len(e.Table.Columns) {
			columnNames = append(columnNames, fmt.Sprintf(c, col.Name))
		}
	}

	paramValues := strings.Repeat("?,", len(e.Table.Columns))
	paramValues = strings.TrimRight(paramValues, ",")

	sql := fmt.Sprintf(template, e.Table.Schema, e.Table.Name,
		strings.Join(columnNames, ","), paramValues)

	for _, rows := range e.Rows {

		var vv []driver.Value
		for _, d := range rows {
			vv = append(vv, d)
		}

		r, err := m.interpolateParams(sql, vv, false)
		if err != nil {
			ErrorLogger.Println("generateInsertSql interpolateParams error %v event  json:%v", err, vv)
			return
		}
		if e.Action == Insert {
			m.insertSqls <- RowInsertInfo{DatabaseName: e.Table.Schema, TableName: e.Table.Name, InsertSql: string(r), Timestamp: e.Header.Timestamp}
			continue
		}
		m.rollBackSqls <- RollBackInfo{DatabaseName: e.Table.Schema, TableName: e.Table.Name,
			RollBackSql: string(r), Timestamp: e.Header.Timestamp, RollType: InsertRollBack}
	}

	return
}

// todo
// generateUpdateSql 回滚update，生成update
func (m *MyEventHandler) generateUpdateSql(e *canal.RowsEvent) {
	template := "UPDATE `%s`.`%s` SET%s WHERE"
	setValue := " `%s`=?"
	var columnNames []string
	c_null := " `%s` IS ?"
	c := " `%s`=?"
	var sql string
	var sets []string
	var err error
	defer func() {
		if err != nil {
			//发送消息

		}
	}()
	// 最小化回滚语句, 当开启时,update语句中未变更的值不再记录到回滚语句中
	minimalMode := m.minimalMode

	if !minimalMode {
		for i, col := range e.Table.Columns {
			// 日志是minimal模式时, 只取有值的新列
			// && uint8(e.ColumnBitmap2[i/8])&(1<<(uint(i)%8)) == uint8(e.ColumnBitmap2[i/8])

			if i < len(e.Table.Columns) {
				sets = append(sets, fmt.Sprintf(setValue, col.Name))
			}
		}
		sql = fmt.Sprintf(template, e.Table.Schema, e.Table.Name,
			strings.Join(sets, ","))
	}

	var (
		oldValues []driver.Value
		newValues []driver.Value
		rollBack  []driver.Value
		sources   []driver.Value
		newSql    string
	)
	// update时, Rows为2的倍数, 双数index为旧值,单数index为新值
	for i, rows := range e.Rows {
		if i%2 == 0 {
			// 旧值
			for j, d := range rows {
				if minimalMode {
					equal := false
					switch v := d.(type) {
					case []byte:
						equal = reflect.DeepEqual(d, e.Rows[i+1][j])
					case decimal.Decimal:
						if newDec, ok := e.Rows[i+1][j].(decimal.Decimal); ok {
							equal = v.Equal(newDec)
						} else {
							equal = false
						}
					default:
						equal = d == e.Rows[i+1][j]
					}
					// 最小化模式下,列如果相等则省略
					if !equal {
						newValues = append(newValues, d)
						if j < len(e.Table.Columns) {
							sets = append(sets, fmt.Sprintf(setValue, e.Table.Columns[j].Name))
						}
					}
				} else {
					newValues = append(newValues, d)
				}
			}
		} else {
			// 新值
			columnNames = nil
			for j, d := range rows {
				oldValues = append(oldValues, d)

				if d == nil {
					columnNames = append(columnNames,
						fmt.Sprintf(c_null, e.Table.Columns[j].Name))
				} else {
					columnNames = append(columnNames,
						fmt.Sprintf(c, e.Table.Columns[j].Name))
				}
			}

			if minimalMode {
				sql = fmt.Sprintf(template, e.Table.Schema, e.Table.Name,
					strings.Join(sets, ","))
				sets = nil
			}
			newSql = strings.Join([]string{sql, strings.Join(columnNames, " AND")}, "")

			sources = append(oldValues, newValues...)
			sourceSql, err := m.interpolateParams(newSql, sources, false)
			if err != nil {
				ErrorLogger.Println("generateUpdateSql interpolateParams error %v event sources json:%v", err, sources)
			}
			m.updateSqls <- RowUpdateInfo{DatabaseName: e.Table.Schema, TableName: e.Table.Name, UpdateSql: string(sourceSql), Timestamp: e.Header.Timestamp}
			rollBack = append(newValues, oldValues...)
			rollSql, err := m.interpolateParams(newSql, rollBack, false)
			if err != nil {
				ErrorLogger.Println("generateUpdateSql interpolateParams error %v event rollBack json:%v", err, rollBack)
			}
			m.rollBackSqls <- RollBackInfo{DatabaseName: e.Table.Schema, TableName: e.Table.Name,
				RollBackSql: string(rollSql), Timestamp: e.Header.Timestamp, RollType: UpdateRollBack}

			//一个update已经处理完成，清空值数据
			oldValues = make([]driver.Value, 0)
			newValues = make([]driver.Value, 0)
			rollBack = make([]driver.Value, 0)
			sources = make([]driver.Value, 0)
			newSql = ""
		}
	}

	return
}

// generateDeleteSql 回滚insert，生成delete
func (m *MyEventHandler) generateDeleteSql(e *canal.RowsEvent) {
	template := "DELETE FROM `%s`.`%s` WHERE"
	var err error
	sql := fmt.Sprintf(template, e.Table.Schema, e.Table.Name)
	defer func() {
		if err != nil {
			//发送消息

		}
	}()
	c_null := " `%s` IS ?"
	c := " `%s`=?"
	var columnNames []string
	for _, rows := range e.Rows {
		columnNames = nil
		var vv []driver.Value
		for i, d := range rows {
			vv = append(vv, d)

			if d == nil {
				columnNames = append(columnNames,
					fmt.Sprintf(c_null, e.Table.Columns[i].Name))
			} else {
				columnNames = append(columnNames,
					fmt.Sprintf(c, e.Table.Columns[i].Name))
			}

		}
		newSql := strings.Join([]string{sql, strings.Join(columnNames, " AND")}, "")
		r, err := m.interpolateParams(newSql, vv, false)
		if err != nil {
			ErrorLogger.Println("generateDeleteSql interpolateParams error %v event  json:%v", err, vv)
		}
		if e.Action == Delete {
			m.deleteSqls <- RowDeleteInfo{DatabaseName: e.Table.Schema, TableName: e.Table.Name, DeleteSql: string(r), Timestamp: e.Header.Timestamp}
			continue
		}
		m.rollBackSqls <- RollBackInfo{DatabaseName: e.Table.Schema, TableName: e.Table.Name,
			RollBackSql: string(r), Timestamp: e.Header.Timestamp, RollType: DeleteRollBack}
	}
	return
}

// pkValuesTraceBuild 解析出pk的值，用来追踪某一个pk的变更
func pkValuesTraceBuild(e *canal.RowsEvent, sourceKey string) (pk bool) {
	for _, row := range e.Rows {
		//todo 10.1.18版本event中没有PKColumns信息，需要进行改造
		for _, colIndex := range e.Table.PKColumns {
			colName := e.Table.Columns[colIndex].Name
			//这里直接转为字符类型，只是用来追踪数据，不会用来做其他操作
			if sourceKey == colName+"_"+fmt.Sprintf("%v", row[colIndex]) {
				//这个event中有这个pk的变更，那么需要返回true
				WarnLogger.Println("pkValuesTraceBuild sourceKey:%s colName:%s  row[colIndex]:%v pkColumns:%v",
					sourceKey, colName, row[colIndex], e.Table.PKColumns)
				return true
			}
		}
	}
	return
}

func pkValuesTraceBuildForm10122(e *canal.RowsEvent, sourceKey string) (pk bool) {
	for _, row := range e.Rows {
		for i, colIndex := range e.Table.Indexes {
			if colIndex.Name != PRIMARY {
				continue
			}
			colName := colIndex.Columns[0]
			//这里直接转为字符类型，只是用来追踪数据，不会用来做其他操作
			if sourceKey == colName+"_"+fmt.Sprintf("%v", row[i]) {
				//这个event中有这个pk的变更，那么需要返回true
				return true
			}
			return
		}
	}
	return
}
