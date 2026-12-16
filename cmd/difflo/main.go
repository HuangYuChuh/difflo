package main

import (
	"flag"
	"fmt"
	"os"

	"github.com/HuangYuChuh/difflo/internal/gateway"
)

const version = "0.1.0-dev"

func main() {
	if len(os.Args) < 2 {
		printUsage()
		os.Exit(2)
	}

	switch os.Args[1] {
	case "version":
		fmt.Printf("difflo %s\n", version)
	case "serve":
		fs := flag.NewFlagSet("serve", flag.ExitOnError)
		addr := fs.String("addr", "127.0.0.1:3426", "HTTP listen address")
		_ = fs.Parse(os.Args[2:])

		srv := gateway.NewServer(*addr, version)
		fmt.Printf("difflo %s listening on http://%s\n", version, *addr)
		if err := srv.ListenAndServe(); err != nil {
			fmt.Fprintf(os.Stderr, "difflo serve error: %v\n", err)
			os.Exit(1)
		}
	default:
		fmt.Fprintf(os.Stderr, "unknown command: %s\n", os.Args[1])
		printUsage()
		os.Exit(2)
	}
}

func printUsage() {
	fmt.Println("Difflo — One flow for every image and video model.")
	fmt.Println("")
	fmt.Println("Usage:")
	fmt.Println("  difflo serve [--addr 127.0.0.1:3426]   Start the Difflo media gateway")
	fmt.Println("  difflo version                         Print Difflo version")
}
