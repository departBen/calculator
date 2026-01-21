package calculator

import (
	"context"
	"database/sql"
	"testing"
	"time"

	_ "github.com/marcboeker/go-duckdb"
)

// Define some mock data structures

// HistoryLoad historical load data (from DB)
type HistoryLoad struct {
	Time  time.Time `db:"time"`
	Value float64   `db:"load_value"`
}

// AdjustFactor adjustment factor (from Excel)
type AdjustFactor struct {
	Date   time.Time `db:"date"`
	Factor float64   `db:"factor"`
}

func TestDuckDBGlue_Integration(t *testing.T) {
	// 1. Initialize DuckDB (Memory mode)
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatalf("Failed to open duckdb: %v", err)
	}
	defer db.Close()

	glue := NewDuckDBGlue(db)
	engine := NewQueryEngine()

	// 2. Register Query Pipeline
	err = engine.RegisterQuery(QueryDefinition{
		Name: "load_prediction_demo",

		// A. Simulate fetching data from different sources
		Fetchers: []DataFetcher{
			fetchHistoryLoad(),  // Simulate getting 24h load data for 2023-01-01
			fetchAdjustFactor(), // Simulate getting adjustment factors for 2023-01-01
		},

		ComputeSteps: []ComputeStep{
			// B. Register Go Slice as DuckDB Table
			glue.RegisterTableStep("history_data", "t_history"),
			glue.RegisterTableStep("factor_data", "t_factor"),

			// C. Execute SQL "Glue" Logic:
			// Requirement: Calculated predicted load = Original Load * Adjustment Factor of the day
			// Challenge: t_history is hourly, t_factor is daily.
			// Solution: JOIN using date_trunc('day', time)
			glue.SQLQueryStep(`
				SELECT 
					h.time,
					h.load_value as original_load,
					f.factor,
					h.load_value * f.factor as predicted_load
				FROM t_history h
				LEFT JOIN t_factor f 
				ON date_trunc('day', h.time) = f.date
				ORDER BY h.time ASC
			`, "final_result"),

			// D. Precision Fix in Go layer (Solve floating point error issue)
			glue.FixPrecision("final_result", "predicted_load", 2),
		},
		FinalResultKey: "final_result",
	})

	if err != nil {
		t.Fatalf("RegisterQuery failed: %v", err)
	}

	// 3. Execute Query
	result, err := engine.Execute(context.Background(), "load_prediction_demo", nil)
	if err != nil {
		t.Fatalf("Execute failed: %v", err)
	}

	// 4. Verify Results
	rows, ok := result.([]map[string]any)
	if !ok {
		t.Fatalf("Result type mismatch, expected []map[string]any, got %T", result)
	}

	// Print first 3 rows for check
	t.Logf("Total rows: %d", len(rows))
	for i, row := range rows {
		if i >= 5 {
			break
		}
		t.Logf("[%d] Time: %v | Original: %.2f | Factor: %.2f | Predicted: %.2f",
			i, row["time"], row["original_load"], row["factor"], row["predicted_load"])
	}

	// Assertions
	if len(rows) != 24 {
		t.Errorf("Expected 24 rows (hours), got %d", len(rows))
	}

	firstRow := rows[0]
	// Original 100 * Factor 1.1 = 110
	expected := 110.0
	actual := firstRow["predicted_load"].(float64)
	if actual != expected {
		t.Errorf("Calculation error: expected %.2f, got %.2f", expected, actual)
	}
}

// --- Mock Data Fetchers ---

func fetchHistoryLoad() FuncDataFetcher {
	return func(pCtx *PipelineContext) error {
		// Simulate generating data from 2023-01-01 00:00 to 23:00
		baseTime := time.Date(2023, 1, 1, 0, 0, 0, 0, time.UTC)
		var data []HistoryLoad

		for i := 0; i < 24; i++ {
			data = append(data, HistoryLoad{
				Time:  baseTime.Add(time.Duration(i) * time.Hour),
				Value: 100.0 + float64(i), // Simple mock values: 100, 101, 102...
			})
		}

		pCtx.RawData["history_data"] = data
		return nil
	}
}

func fetchAdjustFactor() FuncDataFetcher {
	return func(pCtx *PipelineContext) error {
		// Simulate generating adjustment factors for 2023-01-01
		// Assuming it's a holiday, factor is 1.1
		data := []AdjustFactor{
			{
				Date:   time.Date(2023, 1, 1, 0, 0, 0, 0, time.UTC),
				Factor: 1.1,
			},
			{
				Date:   time.Date(2023, 1, 2, 0, 0, 0, 0, time.UTC),
				Factor: 1.2,
			},
		}
		pCtx.RawData["factor_data"] = data
		return nil
	}
}
