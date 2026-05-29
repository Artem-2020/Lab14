package main

import (
	"bufio"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"hash/fnv"
	"math/rand"
	"os"
	"os/signal"
	"path/filepath"
	"sync"
	"syscall"
	"time"
)

type Reading struct {
	ID                 string    `json:"id"`
	Timestamp          time.Time `json:"timestamp"`
	StationID          string    `json:"station_id"`
	FieldID            string    `json:"field_id"`
	Crop               string    `json:"crop"`
	SourceType         string    `json:"source_type"`
	SoilMoisturePct    float64   `json:"soil_moisture_pct"`
	AirTemperatureC    float64   `json:"air_temperature_c"`
	AirHumidityPct     float64   `json:"air_humidity_pct"`
	RainfallMm         float64   `json:"rainfall_mm"`
	WindSpeedMS        float64   `json:"wind_speed_m_s"`
	BatteryVoltage     float64   `json:"battery_voltage"`
	SignalStrengthDBM  int       `json:"signal_strength_dbm"`
	NeedsIrrigation    bool      `json:"needs_irrigation"`
	ValidationWarnings []string  `json:"validation_warnings,omitempty"`
}

type Station struct {
	ID         string
	FieldID    string
	Crop       string
	SourceType string
}

func main() {
	outDir := flag.String("out", "data/raw", "directory for JSONL output files")
	interval := flag.Duration("interval", 500*time.Millisecond, "polling interval per station")
	runFor := flag.Duration("duration", 30*time.Second, "collector lifetime; use 0 to run until signal")
	bufferSize := flag.Int("buffer", 100, "buffered channel capacity")
	batchSize := flag.Int("batch", 25, "records per batch write")
	flushEvery := flag.Duration("flush", 3*time.Second, "max time before flushing a partial batch")
	flag.Parse()

	if err := os.MkdirAll(*outDir, 0o755); err != nil {
		exitWithError("create output directory", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if *runFor > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, *runFor)
		defer cancel()
	}

	readings := make(chan Reading, *bufferSize)
	var wg sync.WaitGroup

	stations := []Station{
		{ID: "FS-101", FieldID: "field-north-01", Crop: "wheat", SourceType: "field_sensor"},
		{ID: "FS-102", FieldID: "field-east-02", Crop: "corn", SourceType: "field_sensor"},
		{ID: "MS-201", FieldID: "field-south-03", Crop: "sunflower", SourceType: "weather_station"},
		{ID: "MS-202", FieldID: "field-west-04", Crop: "soy", SourceType: "weather_station"},
	}

	for _, station := range stations {
		wg.Add(1)
		go collectFromStation(ctx, &wg, station, *interval, readings)
	}

	doneWriting := make(chan error, 1)
	go func() {
		fileName := fmt.Sprintf("agro_readings_%s.jsonl", time.Now().Format("20060102_150405"))
		doneWriting <- batchWriter(filepath.Join(*outDir, fileName), readings, *batchSize, *flushEvery)
	}()

	<-ctx.Done()
	fmt.Println("shutdown requested: stopping collectors and flushing buffered data")
	wg.Wait()
	close(readings)

	if err := <-doneWriting; err != nil {
		exitWithError("write readings", err)
	}

	fmt.Println("collector stopped gracefully")
}

func collectFromStation(ctx context.Context, wg *sync.WaitGroup, station Station, interval time.Duration, out chan<- Reading) {
	defer wg.Done()

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	rng := rand.New(rand.NewSource(time.Now().UnixNano() + stationSeed(station.ID)))
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			reading := simulateReading(rng, station, now.UTC())
			select {
			case out <- reading:
			case <-ctx.Done():
				return
			}
		}
	}
}

func simulateReading(rng *rand.Rand, station Station, ts time.Time) Reading {
	soilMoisture := clamp(normal(rng, 42, 13), 4, 91)
	airTemp := clamp(normal(rng, 23, 8), -8, 42)
	airHumidity := clamp(normal(rng, 62, 16), 18, 99)
	rainfall := 0.0
	if rng.Float64() < 0.18 {
		rainfall = clamp(normal(rng, 4.5, 3), 0.1, 24)
	}

	warnings := make([]string, 0, 2)
	battery := clamp(normal(rng, 3.72, 0.19), 3.05, 4.18)
	if battery < 3.3 {
		warnings = append(warnings, "low_battery")
	}
	if soilMoisture < 18 && rainfall < 1 {
		warnings = append(warnings, "dry_soil")
	}

	return Reading{
		ID:                 fmt.Sprintf("%s-%d-%04d", station.ID, ts.UnixMilli(), rng.Intn(10000)),
		Timestamp:          ts,
		StationID:          station.ID,
		FieldID:            station.FieldID,
		Crop:               station.Crop,
		SourceType:         station.SourceType,
		SoilMoisturePct:    round(soilMoisture, 2),
		AirTemperatureC:    round(airTemp, 2),
		AirHumidityPct:     round(airHumidity, 2),
		RainfallMm:         round(rainfall, 2),
		WindSpeedMS:        round(clamp(normal(rng, 4.2, 2.3), 0, 18), 2),
		BatteryVoltage:     round(battery, 2),
		SignalStrengthDBM:  -1 * (45 + rng.Intn(45)),
		NeedsIrrigation:    soilMoisture < 28 && rainfall < 2,
		ValidationWarnings: warnings,
	}
}

func batchWriter(path string, input <-chan Reading, batchSize int, flushEvery time.Duration) error {
	file, err := os.Create(path)
	if err != nil {
		return err
	}
	defer file.Close()

	writer := bufio.NewWriterSize(file, 64*1024)
	defer writer.Flush()

	batch := make([]Reading, 0, batchSize)
	ticker := time.NewTicker(flushEvery)
	defer ticker.Stop()

	flush := func() error {
		for _, reading := range batch {
			line, err := json.Marshal(reading)
			if err != nil {
				return err
			}
			if _, err := writer.Write(append(line, '\n')); err != nil {
				return err
			}
		}
		batch = batch[:0]
		return writer.Flush()
	}

	for {
		select {
		case reading, ok := <-input:
			if !ok {
				return flush()
			}
			batch = append(batch, reading)
			if len(batch) >= batchSize {
				if err := flush(); err != nil {
					return err
				}
			}
		case <-ticker.C:
			if len(batch) > 0 {
				if err := flush(); err != nil {
					return err
				}
			}
		}
	}
}

func normal(rng *rand.Rand, mean, stddev float64) float64 {
	return rng.NormFloat64()*stddev + mean
}

func clamp(value, minValue, maxValue float64) float64 {
	if value < minValue {
		return minValue
	}
	if value > maxValue {
		return maxValue
	}
	return value
}

func round(value float64, precision float64) float64 {
	scale := 1.0
	for i := 0; i < int(precision); i++ {
		scale *= 10
	}
	return float64(int(value*scale+0.5)) / scale
}

func stationSeed(id string) int64 {
	hash := fnv.New32a()
	_, _ = hash.Write([]byte(id))
	return int64(hash.Sum32())
}

func exitWithError(action string, err error) {
	fmt.Fprintf(os.Stderr, "failed to %s: %v\n", action, err)
	os.Exit(1)
}
