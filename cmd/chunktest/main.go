package main

import (
	"fmt"
	"log"

	"cs4390/peer"
)

func main() {
	// describe two peers that both have the complete test file
	sources := []peer.PeerSource{
		{
			Address:   "127.0.0.1:9001",
			Start:     0,
			End:       2500,
			Timestamp: 100,
		},
		{
			Address:   "127.0.0.1:9002",
			Start:     0,
			End:       2500,
			Timestamp: 200,
		},
	}

	// download the file using at most two concurrent workers
	err := peer.DownloadFromPeers(
		sources,
		"large-example.txt",
		"concurrent-example.txt",
		2500,
		2,
	)
	if err != nil {
		log.Fatal(err)
	}

	fmt.Println("Concurrent download finished")
}