package calculator

import (
	"context"
	"database/sql"
	"fmt"
	"math"
	"reflect"
	"strings"
	"time"
)

// DuckDBGlue acts as an "in-memory glue" for heterogeneous data.
// It allows registering Go Slices from different sources (Excel, API, DB) as DuckDB tables,
// enabling the use of powerful SQL JOINs to combine and analyze them.
type DuckDBGlue struct {
	db *sql.DB
}

// NewDuckDBGlue creates a new glue layer instance.
func NewDuckDBGlue(db *sql.DB) *DuckDBGlue {
	return &DuckDBGlue{db: db}
}

// RegisterTableStep returns a computation step that registers a slice from RawData/ComputedData as a DuckDB table.
// Core logic:
// 1. Dynamically analyze the Go Struct structure.
// 2. Automatically generate CREATE TABLE statement.
// 3. Batch INSERT data into DuckDB memory.
func (g *DuckDBGlue) RegisterTableStep(dataKey string, tableName string) ComputeStep {
	return FuncComputeStep(func(pCtx *PipelineContext) error {
		// 1. Try to get data from RawData or ComputedData
		data, ok := pCtx.RawData[dataKey]
		if !ok {
			data, ok = pCtx.ComputedData[dataKey]
			if !ok {
				return fmt.Errorf("DuckDBGlue: Data key '%s' not found", dataKey)
			}
		}

		// 2. Use reflection to check data type
		val := reflect.ValueOf(data)
		if val.Kind() != reflect.Slice {
			return fmt.Errorf("DuckDBGlue: Data '%s' must be a Slice, actual type is %T", dataKey, data)
		}
		if val.Len() == 0 {
			// Create an empty table for empty data to prevent subsequent SQL errors.
			// However, we need to know the struct type. If the slice is empty, the type cannot be inferred (edge case).
			// Simple handling: If empty, skip registration (subsequent SQL might fail, or user needs to ensure at least one record or provide type).
			// Better approach: Allow user to pass an empty struct instance. Assuming non-empty for simplicity here.
			return nil
		}

		// 3. Get element type (supports []*Struct or []Struct)
		elemType := val.Type().Elem()
		if elemType.Kind() == reflect.Ptr {
			elemType = elemType.Elem()
		}
		if elemType.Kind() != reflect.Struct {
			return fmt.Errorf("DuckDBGlue: Slice elements must be structs")
		}

		// 4. Build CREATE TABLE statement
		var colDefs []string
		var colNames []string
		for i := 0; i < elemType.NumField(); i++ {
			field := elemType.Field(i)
			// Prioritize `db` tag, default to lowercase field name
			colName := field.Tag.Get("db")
			if colName == "" {
				colName = strings.ToLower(field.Name)
			}
			sqlType := g.goTypeToSQLType(field.Type.Kind(), field.Type)

			colDefs = append(colDefs, fmt.Sprintf("%s %s", colName, sqlType))
			colNames = append(colNames, colName)
		}

		createSQL := fmt.Sprintf("CREATE OR REPLACE TABLE %s (%s)", tableName, strings.Join(colDefs, ", "))
		if _, err := g.db.ExecContext(pCtx.Ctx, createSQL); err != nil {
			return fmt.Errorf("DuckDBGlue: Create table failed [%s]: %w", createSQL, err)
		}

		// 5. Insert data
		// Use transaction for batch insert performance
		tx, err := g.db.BeginTx(pCtx.Ctx, nil)
		if err != nil {
			return err
		}
		defer tx.Rollback()

		placeholders := strings.Repeat("?,", len(colNames))
		placeholders = placeholders[:len(placeholders)-1]
		insertSQL := fmt.Sprintf("INSERT INTO %s VALUES (%s)", tableName, placeholders)

		stmt, err := tx.PrepareContext(pCtx.Ctx, insertSQL)
		if err != nil {
			return err
		}
		defer stmt.Close()

		for i := 0; i < val.Len(); i++ {
			elem := val.Index(i)
			if elem.Kind() == reflect.Ptr {
				elem = elem.Elem()
			}

			var args []any
			for j := 0; j < elem.NumField(); j++ {
				args = append(args, elem.Field(j).Interface())
			}

			if _, err := stmt.Exec(args...); err != nil {
				return fmt.Errorf("DuckDBGlue: Insert data failed (row %d): %w", i, err)
			}
		}

		return tx.Commit()
	})
}

// SQLQueryStep returns a computation step: execute SQL and store the result back into Pipeline.
// This is where the "glue" works: connecting previously registered tables via SQL.
func (g *DuckDBGlue) SQLQueryStep(sql string, resultKey string) ComputeStep {
	return FuncComputeStep(func(pCtx *PipelineContext) error {
		rows, err := g.db.QueryContext(pCtx.Ctx, sql)
		if err != nil {
			return fmt.Errorf("DuckDBGlue: SQL execution failed: %w", err)
		}
		defer rows.Close()

		// Dynamically parse result set into []map[string]any
		columns, _ := rows.Columns()
		var result []map[string]any

		for rows.Next() {
			// Prepare container to receive data
			values := make([]any, len(columns))
			valuePtrs := make([]any, len(columns))
			for i := range values {
				valuePtrs[i] = &values[i]
			}

			if err := rows.Scan(valuePtrs...); err != nil {
				return err
			}

			rowMap := make(map[string]any)
			for i, col := range columns {
				val := values[i]

				// DuckDB driver might return []byte, convert to string for friendliness
				if b, ok := val.([]byte); ok {
					rowMap[col] = string(b)
				} else {
					rowMap[col] = val
				}
			}
			result = append(result, rowMap)
		}

		pCtx.ComputedData[resultKey] = result
		return nil
	})
}

// goTypeToSQLType simple type mapping
func (g *DuckDBGlue) goTypeToSQLType(k reflect.Kind, t reflect.Type) string {
	if t == reflect.TypeOf(time.Time{}) {
		return "TIMESTAMP"
	}
	switch k {
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64, reflect.Uint, reflect.Uint8:
		return "BIGINT"
	case reflect.Float32, reflect.Float64:
		return "DOUBLE"
	case reflect.Bool:
		return "BOOLEAN"
	default:
		return "VARCHAR"
	}
}

// FixPrecision [Data Cleaning] Fix precision of specified field in result set (Rounding).
// This is a helper tool to solve potential minor errors in SQL floating point calculations (e.g., 110.00000000000001).
// dataKey: Data key in Pipeline
// field: Field name to fix
// places: Decimal places to keep
func (g *DuckDBGlue) FixPrecision(dataKey string, field string, places int) ComputeStep {
	return FuncComputeStep(func(pCtx *PipelineContext) error {
		// Prioritize looking in ComputedData, as it's usually processing SQL results
		data, ok := pCtx.ComputedData[dataKey]
		if !ok {
			data, ok = pCtx.RawData[dataKey]
			if !ok {
				return fmt.Errorf("FixPrecision: Data key '%s' not found", dataKey)
			}
		}

		rows, ok := data.([]map[string]any)
		if !ok {
			return fmt.Errorf("FixPrecision: 数据 '%s' 不是 []map[string]any 类型", dataKey)
		}

		pow := math.Pow(10, float64(places))

		for _, row := range rows {
			val, exists := row[field]
			if !exists {
				continue
			}

			// DuckDB DOUBLE maps to float64
			if f, ok := val.(float64); ok {
				row[field] = math.Round(f*pow) / pow
			}
		}

		return nil
	})
}

// TableExists [缓存辅助] 检查 DuckDB 中是否存在指定的表
// 这允许用户利用 DuckDB 作为中间结果的缓存层
func (g *DuckDBGlue) TableExists(ctx context.Context, tableName string) (bool, error) {
	var count int
	// 查询 duckdb 系统表 information_schema.tables
	err := g.db.QueryRowContext(ctx,
		"SELECT count(*) FROM information_schema.tables WHERE table_name = ?",
		tableName,
	).Scan(&count)

	if err != nil {
		return false, err
	}
	return count > 0, nil
}

// DebugTable [Debug Tool] Prints the first N rows of a table to the console.
// Useful for quickly inspecting DuckDB memory table contents when SQL execution fails or data is incorrect.
func (g *DuckDBGlue) DebugTable(ctx context.Context, tableName string, limit int) {
	if limit <= 0 {
		limit = 5
	}
	fmt.Printf(">>> [DEBUG] Table: %s (Limit %d) <<<\n", tableName, limit)

	rows, err := g.db.QueryContext(ctx, fmt.Sprintf("SELECT * FROM %s LIMIT %d", tableName, limit))
	if err != nil {
		fmt.Printf("    Query Failed: %v\n", err)
		return
	}
	defer rows.Close()

	cols, _ := rows.Columns()
	// Print Header
	for _, col := range cols {
		fmt.Printf("| %-15s ", col)
	}
	fmt.Println("|")
	fmt.Println(strings.Repeat("-", len(cols)*18))

	// Print Data
	for rows.Next() {
		values := make([]any, len(cols))
		valuePtrs := make([]any, len(cols))
		for i := range values {
			valuePtrs[i] = &values[i]
		}
		rows.Scan(valuePtrs...)

		for _, val := range values {
			strVal := fmt.Sprintf("%v", val)
			if b, ok := val.([]byte); ok {
				strVal = string(b)
			}
			if len(strVal) > 15 {
				strVal = strVal[:12] + "..."
			}
			fmt.Printf("| %-15s ", strVal)
		}
		fmt.Println("|")
	}
	fmt.Println(">>> [DEBUG END] <<<")
}
