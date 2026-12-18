package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"slices"
	"time"
)

// measure includes stream and ephemeral key creation, sending, signature checks,
// the Swift JSON pipe, tensor creation, CPU inference and the final signed reply.
func measure(in io.Reader, out io.Writer, exe, model string) error {
	if exe == "" || model == "" {
		return errors.New("specify both -predictor and -model")
	}
	var data batch
	d := json.NewDecoder(in)
	d.DisallowUnknownFields()
	if err := d.Decode(&data); err != nil {
		return err
	}
	if len(data.Inputs) != len(data.Targets) || len(data.Inputs) == 0 || d.Decode(new(any)) != io.EOF {
		return errors.New("expected aligned nonempty inputs and targets")
	}
	cmd := exec.Command(exe, "--serve", model)
	cmd.Stderr = os.Stderr
	req, err := cmd.StdinPipe()
	if err != nil {
		return err
	}
	resp, err := cmd.StdoutPipe()
	if err != nil {
		return err
	}
	if err = cmd.Start(); err != nil {
		return err
	}
	defer func() {
		req.Close()
		if cmd.ProcessState == nil {
			cmd.Process.Kill()
			cmd.Wait()
		}
	}()
	encoder, decoder := json.NewEncoder(req), json.NewDecoder(resp)
	decide := func(x [voices][fields]int) (number, error) {
		for _, row := range x {
			for i := 0; i < 8; i++ {
				if row[i] != x[0][i] || row[16+i]+row[24+i] > 1 {
					return 0, errors.New("inconsistent state or conflicting update")
				}
			}
		}
		if err := encoder.Encode(x); err != nil {
			return 0, err
		}
		var choice number
		err := decoder.Decode(&choice)
		return choice, err
	}
	const warmup = 25
	for i := 0; i < warmup; i++ {
		if _, err := exchange(i, data.Inputs[i%len(data.Inputs)], decide); err != nil {
			return err
		}
	}
	n := len(data.Inputs)
	samples := make([]float64, n)
	var sum float64
	var correct int
	for i, rows := range data.Inputs {
		start := time.Now()
		trial, err := exchange(warmup+i, rows, decide)
		samples[i] = float64(time.Since(start)) / 1e3
		if err != nil {
			return fmt.Errorf("decision %d: %w", i, err)
		}
		sum += samples[i]
		if trial.Pick == int(data.Targets[i]) {
			correct++
		}
	}
	if err = req.Close(); err != nil {
		return err
	}
	if err = cmd.Wait(); err != nil {
		return err
	}
	slices.Sort(samples)
	return json.NewEncoder(out).Encode(map[string]any{
		"samples": n, "correct": correct, "verified_frames": n * 4, "warmup": warmup,
		"mean_us": sum / float64(n), "p50_us": samples[(n-1)/2], "p95_us": samples[(95*n-1)/100],
		"decisions_per_second": float64(n) * 1e6 / sum,
	})
}
