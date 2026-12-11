// Command checker checks normalized benchmark histories with Porcupine.
package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"os"
	"runtime/debug"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/anishathalye/porcupine"
)

type record struct {
	Client        string
	Sequence      *int64
	Key           string
	Operation     string
	Outcome       string
	InputValueID  string
	OutputValueID string
	InvocationNs  *int64
	ResponseNs    *int64
}

type registerInput struct {
	write   bool
	pending bool
	value   string
}

func registerModel(key string) porcupine.Model {
	return porcupine.Model{
		Init: func() any { return "genesis:" + strings.TrimPrefix(key, "key-") },
		Step: func(state, input, output any) (bool, any) {
			op := input.(registerInput)
			if op.write {
				return true, op.value
			}
			return state == output, state
		},
	}
}

func registerHistories(records []record) (map[string][]porcupine.Operation, int, error) {
	type identity struct {
		client   string
		sequence int64
	}
	seen := make(map[identity]bool)
	writes := make(map[string]bool)
	observed := make(map[string]map[string]bool)
	histories := make(map[string][]porcupine.Operation)
	successes := 0
	for _, row := range records {
		if row.Client == "" || row.Sequence == nil || *row.Sequence < 0 {
			return nil, 0, errors.New("invalid request identity")
		}
		id := identity{row.Client, *row.Sequence}
		request := fmt.Sprintf("%s/%d", id.client, id.sequence)
		index, err := strconv.Atoi(strings.TrimPrefix(row.Key, "key-"))
		if seen[id] || err != nil || index < 0 || index >= 100_000 || "key-"+strconv.Itoa(index) != row.Key {
			return nil, 0, fmt.Errorf("invalid key or duplicate request %s", request)
		}
		seen[id] = true
		switch row.Operation {
		case "PUT":
			if row.OutputValueID != "" || !strings.HasPrefix(row.InputValueID, "write:") ||
				row.InputValueID == "write:" || writes[row.InputValueID] {
				return nil, 0, fmt.Errorf("invalid or reused write value ID for %s", request)
			}
			writes[row.InputValueID] = true
		case "GET":
			if row.InputValueID != "" {
				return nil, 0, fmt.Errorf("unexpected GET input value for %s", request)
			}
		default:
			return nil, 0, fmt.Errorf("invalid operation for %s", request)
		}

		switch row.Outcome {
		case "CLIENT_CAPACITY", "EXPIRED_BEFORE_SEND":
			if row.InvocationNs != nil || row.ResponseNs != nil || row.OutputValueID != "" {
				return nil, 0, fmt.Errorf("unexpected submission for %s", request)
			}
			continue
		case "DEFINITE_FAILURE", "SUCCESS":
			if row.ResponseNs == nil {
				return nil, 0, fmt.Errorf("missing response time for %s", request)
			}
		case "INDETERMINATE":
		default:
			return nil, 0, fmt.Errorf("invalid outcome for %s", request)
		}
		if row.InvocationNs == nil || *row.InvocationNs < 0 ||
			(row.ResponseNs != nil && *row.ResponseNs < *row.InvocationNs) {
			return nil, 0, fmt.Errorf("invalid event times for %s", request)
		}
		complete := row.ResponseNs != nil && row.Outcome != "DEFINITE_FAILURE"
		write := row.Operation == "PUT"
		if (row.OutputValueID != "") != (complete && !write) {
			return nil, 0, fmt.Errorf("invalid observed value for %s", request)
		}
		if row.Outcome == "DEFINITE_FAILURE" || (!write && !complete) {
			continue
		}
		end := int64(math.MaxInt64)
		if complete {
			end = *row.ResponseNs
			successes++
			if !write {
				if observed[row.Key] == nil {
					observed[row.Key] = make(map[string]bool)
				}
				observed[row.Key][row.OutputValueID] = true
			}
		}
		histories[row.Key] = append(histories[row.Key], porcupine.Operation{
			Call: *row.InvocationNs, Return: end,
			Input:  registerInput{write: write, pending: !complete, value: row.InputValueID},
			Output: row.OutputValueID, Metadata: request,
		})
	}

	// A pending PUT with a unique value is required iff a completed GET returned
	// it. Removing any other pending PUT from a legal order preserves all read
	// results. Give required pending PUTs an open-ended interval: a local timeout
	// cannot prevent their effects later in the history.
	for key, ops := range histories {
		kept := ops[:0]
		for _, op := range ops {
			in := op.Input.(registerInput)
			if !in.pending || observed[key][in.value] {
				kept = append(kept, op)
			}
		}
		if len(kept) == 0 {
			delete(histories, key)
		} else {
			histories[key] = kept
		}
	}
	return histories, successes, nil
}

type verdict struct {
	Status               string   `json:"status"`
	Reason               string   `json:"reason,omitempty"`
	Key                  string   `json:"key,omitempty"`
	Operations           []string `json:"operations,omitempty"`
	SuccessfulOperations int      `json:"successfulOperations,omitempty"`
	Keys                 int      `json:"keys,omitempty"`
	EngineVersion        string   `json:"engineVersion,omitempty"`
}

func check(records []record, timeout time.Duration, maxOperations int) verdict {
	deadline := time.Now().Add(timeout)
	histories, successes, err := registerHistories(records)
	if err != nil {
		return verdict{Status: "UNKNOWN", Reason: err.Error()}
	}
	if successes == 0 {
		return verdict{Status: "UNKNOWN", Reason: "no observed successful operations"}
	}
	keys := make([]string, 0, len(histories))
	for key := range histories {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	var limited verdict
	for _, key := range keys {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return verdict{Status: "UNKNOWN", Key: key, Reason: "checker time limit"}
		}
		ops := histories[key]
		if len(ops) > maxOperations {
			if limited.Status == "" {
				limited = verdict{Status: "UNKNOWN", Key: key, Reason: "per-register operation limit"}
			}
			continue
		}
		switch porcupine.CheckOperationsTimeout(registerModel(key), ops, remaining) {
		case porcupine.Illegal:
			failure := verdict{Status: "FAIL", Key: key}
			for _, op := range ops {
				failure.Operations = append(failure.Operations, op.Metadata.(string))
			}
			return failure
		case porcupine.Unknown:
			return verdict{Status: "UNKNOWN", Key: key, Reason: "Porcupine time limit"}
		}
	}
	if limited.Status != "" {
		return limited
	}
	return verdict{Status: "PASS", SuccessfulOperations: successes, Keys: len(histories)}
}

func run(input io.Reader, output io.Writer, timeout time.Duration, maxOperations int) error {
	if timeout <= 0 || maxOperations <= 0 {
		return errors.New("checker limits must be positive")
	}
	decoder := json.NewDecoder(input)
	var records []record
	if err := decoder.Decode(&records); err != nil {
		return err
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return errors.New("unexpected data after history")
	}
	result := check(records, timeout, maxOperations)
	if info, ok := debug.ReadBuildInfo(); ok {
		for _, dep := range info.Deps {
			if dep.Path == "github.com/anishathalye/porcupine" {
				result.EngineVersion = dep.Version
				break
			}
		}
	}
	return json.NewEncoder(output).Encode(result)
}

func main() {
	timeout := flag.Duration("timeout", 10*time.Second, "total checking time")
	maxOperations := flag.Int("max-operations-per-key", 4096, "maximum modeled operations for a key")
	flag.Parse()
	if err := run(os.Stdin, os.Stdout, *timeout, *maxOperations); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
