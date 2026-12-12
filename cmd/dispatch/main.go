// Command dispatch runs one strategy against a scripts/with-stack project.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"asyncflow-dispatch-lab/internal/lab"
)

func main() {
	strategy := flag.String("strategy", "", "A, B, C, D (polling) or E (CDC)")
	watermark := flag.String("watermark", "", "naive or safe, required for polling")
	resume := flag.Bool("resume", false, "restart only the E consumer with an existing connector")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	err := run(ctx, *strategy, lab.Watermark(*watermark), *resume)
	if err != nil && !(ctx.Err() != nil && errors.Is(err, context.Canceled)) {
		log.Fatal(err)
	}
}

func run(ctx context.Context, strategy string, watermark lab.Watermark, resume bool) error {
	switch strategy {
	case "A", "B", "C", "D":
		if resume || (watermark != lab.Naive && watermark != lab.Safe) {
			return errors.New("polling requires -watermark naive or safe and no -resume")
		}
	case "E":
		if watermark != "" {
			return errors.New("CDC does not use a polling watermark")
		}
	default:
		return errors.New("specify -strategy A, B, C, D or E")
	}
	setup, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	db, err := lab.Open(setup)
	if err != nil {
		return err
	}
	defer db.Close()
	if strategy == "E" {
		if !resume {
			if err := db.StartConnector(setup); err != nil {
				return err
			}
		}
		cdc, err := lab.NewCDC(setup, db)
		if err != nil {
			return err
		}
		defer cdc.Close()
		fmt.Println("READY")
		return cdc.Run(ctx)
	}
	p, err := lab.NewPoller(setup, db, watermark)
	if err != nil {
		return err
	}
	defer p.Close()
	plan, err := p.Explain(setup)
	if err != nil {
		return err
	}
	fmt.Println(plan)
	fmt.Println("READY")
	return p.Run(ctx, strategy)
}
