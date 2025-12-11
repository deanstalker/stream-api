package main

import (
	"errors"
	"log"
	"math/rand"
	"net/http"
	"os"
	"strings"
	"time"

	controller "github.com/deanstalker/stream-api/pkg/controller"
)

func main() {
	rand.NewSource(time.Now().UnixNano())

	port := os.Getenv("PORT")
	if strings.TrimSpace(port) == "" {
		port = "8080"
	}

	app := controller.NewApp()

	srv := &http.Server{
		Addr:         ":" + port,
		Handler:      app.Routes(),
		ReadTimeout:  10 * time.Second,
		WriteTimeout: 15 * time.Second,
		IdleTimeout:  60 * time.Second,
	}

	log.Printf("bmac-api listening on port %s\n", port)
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatalf("server error: %v", err)
	}
}
