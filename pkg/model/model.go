package model

import "time"

// Donation ...
type Donation struct {
	Title     string    `json:"title"`   // matches JS 'title'
	Author    string    `json:"author"`  // matches JS 'author'
	Amount    float64   `json:"amount"`  // if present in JS
	Message   string    `json:"message"` // message / note
	Source    string    `json:"source"`  // "manual" | "rss" | "random" | "test"
	CreatedAt time.Time `json:"createdAt"`
}
