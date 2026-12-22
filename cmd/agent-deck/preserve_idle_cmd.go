package main

import (
	"errors"
	"flag"
	"fmt"
	"time"

	"github.com/asheshgoplani/agent-deck/internal/session"
	"github.com/asheshgoplani/agent-deck/internal/statedb"
)

const (
	preserveIdleDefaultTTLSecs = 60
	preserveIdleMinTTLSecs     = 5
	preserveIdleMaxTTLSecs     = 300
)

func handleSessionPreserveIdle(profile string, args []string) {
	fs := flag.NewFlagSet("session preserve-idle", flag.ContinueOnError)
	ttlSecs := fs.Int("ttl", preserveIdleDefaultTTLSecs, "Arm validity window before running starts (5..300 seconds)")
	cancel := fs.Bool("cancel", false, "Cancel an unstarted arm matching --token")
	token := fs.String("token", "", "Arm token returned when arming (required with --cancel)")
	jsonOutput := fs.Bool("json", false, "Output as JSON")
	quiet := fs.Bool("quiet", false, "Minimal output")
	quietShort := fs.Bool("q", false, "Minimal output (short)")

	fs.Usage = func() {
		fmt.Println("Usage: agent-deck session preserve-idle <id|title> [options]")
		fmt.Println()
		fmt.Println("Arm or cancel a one-shot preserve-idle marker for cross-session handoffs.")
		fmt.Println("When armed on an idle session, the next clean turn completion returns to idle")
		fmt.Println("without turning the session into unread waiting. Pre-existing unread waiting")
		fmt.Println("sessions are never armed.")
		fmt.Println()
		fmt.Println("Options:")
		fs.PrintDefaults()
	}

	if err := parseCLIFlags(fs, normalizeArgs(fs, args)); err != nil {
		exitCLI(1)
	}

	identifier := fs.Arg(0)
	out := NewCLIOutput(*jsonOutput, *quiet || *quietShort)

	if identifier == "" {
		out.Error("session <id|title> required", ErrCodeInvalidOperation)
		if !*jsonOutput {
			fs.Usage()
		}
		exitCLI(1)
	}

	if *cancel {
		if *token == "" {
			out.Error("--token is required with --cancel", ErrCodeInvalidOperation)
			exitCLI(1)
		}
	} else {
		if *ttlSecs < preserveIdleMinTTLSecs || *ttlSecs > preserveIdleMaxTTLSecs {
			out.Error(
				fmt.Sprintf("--ttl must be between %d and %d seconds", preserveIdleMinTTLSecs, preserveIdleMaxTTLSecs),
				ErrCodeInvalidOperation,
			)
			exitCLI(1)
		}
	}

	storage, instances, _, err := loadSessionDataFor(profile, session.ExistingProfileOnly)
	if err != nil {
		out.Error(err.Error(), ErrCodeNotFound)
		exitCLI(1)
	}
	defer func() { _ = storage.Close() }()

	inst, errMsg, errCode := ResolveSession(identifier, instances)
	if inst == nil {
		out.Error(errMsg, errCode)
		if errCode == ErrCodeNotFound {
			exitCLI(2)
		}
		exitCLI(1)
		return
	}

	db := storage.GetDB()
	if db == nil {
		out.Error("state database unavailable", ErrCodeInvalidOperation)
		exitCLI(1)
	}

	if *cancel {
		canceled, err := db.CancelPreserveIdle(inst.ID, *token)
		if err != nil {
			out.Error(err.Error(), ErrCodeInvalidOperation)
			exitCLI(1)
		}
		msg := fmt.Sprintf("preserve-idle cancel for %s: canceled=%v", inst.ID, canceled)
		out.Success(msg, map[string]any{
			"id":       inst.ID,
			"canceled": canceled,
		})
		return
	}

	res, err := db.ArmPreserveIdle(inst.ID, time.Duration(*ttlSecs)*time.Second, time.Now())
	if err != nil {
		code := ErrCodeInvalidOperation
		if errors.Is(err, statedb.ErrPreserveIdleNotFound) {
			code = ErrCodeNotFound
		}
		out.Error(err.Error(), code)
		if code == ErrCodeNotFound {
			exitCLI(2)
		}
		exitCLI(1)
	}

	payload := map[string]any{
		"id":    inst.ID,
		"armed": res.Armed,
	}
	if res.Armed {
		payload["token"] = res.Token
		payload["armed_at"] = res.ArmedAt.UnixMilli()
		payload["expires_at"] = res.ExpiresAt.UnixMilli()
		out.Success(fmt.Sprintf("preserve-idle armed for %s", inst.ID), payload)
		return
	}
	payload["reason"] = res.Reason
	out.Success(fmt.Sprintf("preserve-idle skipped for %s (%s)", inst.ID, res.Reason), payload)
}
