package peer

import (
	"errors"
	"fmt"
	"os"
	"sort"
)

// describes a peer that can supply a certain range of bytes (which peer can i get chunk X from?)
type PeerSource struct{
	Address string // IP and port of the peer (e.g., 192.168.1.20:9001)
	Start int64 // start of the byte range for the file chunk the peer can supply (included)
	End int64 // end of the byte range for the file chunk the peer can supply (excluded)
	Timestamp int64 // time of this peer's last tracker update
}

// download non-overlapping chunks from different peers concurrently
func DownloadFromPeers(peers []PeerSource, filename string, outputPath string, filesize int64, maxWorkers int) error {
	// check if filesize is negative
	if filesize < 0{
		return fmt.Errorf("filsize cannot be negative")
	}

	// check that worker limit is at least 1 (must be able to download at least one chunk at once)
	if maxWorkers < 1{
		return fmt.Errorf("worker limit must be at least 1")
	}

	// create a separate list of peers so "sort" doesn't change the caller's order of peers
	sources := append([]PeerSource(nil), peers...)

	// sort the new list with newest timestamps going first
	sort.SliceStable(sources, func(i, j int) bool{
		return sources[i].Timestamp > sources[j].Timestamp
	})

	// keep progress beside the downloaded file using a separate filename
	progressPath := outputPath + ".progress.json"

	// try to load a record from an earlier download
	progress, err := LoadDownloadProgress(progressPath)
	resuming := false

	if err == nil {
		// make sure this record belongs to the file being requested
		if progress.Filename != filename || progress.Filesize != filesize {
			return fmt.Errorf("saved progress does not match the requested file")
		}

		resuming = true
	} else if errors.Is(err, os.ErrNotExist) {
		// create a new record if no earlier progress file exists
		progress, err = NewDownloadProgress(filename, filesize)
		if err != nil {
			return err
		}
	} else {
		// do not ignore an unreadable or damaged progress record
		return err
	}

	var output *os.File

	if resuming {
		// reopen the partial file without erasing its existing bytes
		output, err = os.OpenFile(outputPath, os.O_RDWR, 0644)
	} else {
		// create a new file without overwriting an existing file
		output, err = os.OpenFile(
			outputPath,
			os.O_RDWR|os.O_CREATE|os.O_EXCL,
			0644,
		)
	}

	if err != nil {
		return fmt.Errorf("open output file: %w", err)
	}
	defer output.Close()

	if resuming {
		// get the size of the existing partial file
		info, err := output.Stat()
		if err != nil {
			return fmt.Errorf("check partial file: %w", err)
		}

		// each completed chunk must still have all its bytes in the file
		for i, completed := range progress.Completed {
			if !completed {
				continue
			}

			end := int64(i)*progress.ChunkSize +
				min(progress.ChunkSize, filesize-int64(i)*progress.ChunkSize)

			if info.Size() < end {
				return fmt.Errorf("partial file is missing previously completed bytes")
			}
		}
	} else {
		// save the initial record before requesting any chunks
		if err := SaveDownloadProgress(progressPath, progress); err != nil {
			return err
		}
	}

	// describes one chunk along with all peers that can supply it
	type chunkJob struct {
		Start int64 // start of the chunk 
		End int64 // end of the chunk
		Addresses []string // addresses of all peers that can supply the chunk
	}
	
	// identifies which chunk finished and whether it succeeded
	type chunkResult struct {
		Index int
		Err error
	}

	// work through the file starting from the first byte
	for start := int64(0); start < filesize; {
		
		// create a batch of concurrent downloads (at most maxWorkers)
		var jobs []chunkJob // empty set of download jobs
		usedPeers := make(map[string]bool) // a map of addresses to bool vals; if an address is in the map, return true
		next := start // starting byte of the next chunk to schedule

		for next < filesize && len(jobs) < maxWorkers {
			// calculate the chunk's end
			length := int64(1024) // max chunk size

			// if the next chunk size is less than max length, make max length filesize = next
			if filesize - next < length {
				length = filesize - next
			}
			end := next + length

			// find this chunk's position in the progress record
			index := int(next / progress.ChunkSize)

			// skip bytes that were already downloaded successfully
			if progress.Completed[index] {
				next = end
				continue
			}

			// a list of all peers that have the chunk range requested
			var candidates []string
			seen := make(map[string]bool)

			// loop through all peer sources and check the chunk range matches requested chunk range
			for _,source := range sources{
				if source.Start <= next && source.End >= end && !seen[source.Address]{
					candidates = append(candidates, source.Address) // add address to candidates list
					seen[source.Address] = true // mark this address as seen
				}
			}
			
			// choose the newest eligible peer not already used
			chosen := -1
			for i, address := range candidates{
				// if the peer was not used, the chosen index is selected; choose this peer and break loop
				if !usedPeers[address]{
					chosen = i
					break
				}
			}

			// check if no peer was chosen
			if chosen == -1{
				// run the current batch before assigning these peers more work
				if len(jobs) > 0{
					break
				}

				// for an empty peer list, return an error
				return fmt.Errorf("no eligible peer for bytes [%d, %d)", next, end)
			}

			// try the chosen peer first
			addresses := []string{candidates[chosen]}
			for i, address := range candidates{
				// append NON chosen candidates to the end of addresses (in case of failure with chosen candidate)
				if i != chosen{
					addresses = append(addresses, address)
				}
			}

			// create a job and add it to the jobs list
			jobs = append(jobs, chunkJob{
				Start: next,
				End: end,
				Addresses: addresses,
			})

			// set the chosen peer as used
			usedPeers[candidates[chosen]] = true
			
			// move scheduling position forward
			next = end
		}

		// allow each worker to report its chunk index and result
		results := make(chan chunkResult, len(jobs))

		for _, job := range jobs {
			// download and write each chunk in a separate goroutine
			go func(job chunkJob) {
				index := int(job.Start / progress.ChunkSize)

				var chunk []byte
				var downloadErr error

				// try eligible peers until one supplies the chunk
				for _, address := range job.Addresses {
					chunk, downloadErr = DownloadChunk(
						address,
						filename,
						job.Start,
						job.End,
					)
					if downloadErr == nil {
						break
					}
				}

				// report failure without marking the chunk complete
				if downloadErr != nil {
					results <- chunkResult{
						Index: index,
						Err: fmt.Errorf(
							"download bytes [%d, %d): %w",
							job.Start,
							job.End,
							downloadErr,
						),
					}
					return
				}

				// place the bytes at their correct position in the file
				written, writeErr := output.WriteAt(chunk, job.Start)
				if writeErr != nil {
					results <- chunkResult{Index: index, Err: writeErr}
					return
				}

				// reject a write that did not save the entire chunk
				if written != len(chunk) {
					results <- chunkResult{
						Index: index,
						Err:   fmt.Errorf("incomplete chunk write"),
					}
					return
				}

				// report success; the coordinator will save the completion flag
				results <- chunkResult{Index: index}
			}(job)
		}

		// collect every result so no worker is left writing when we return
		var batchErr error
		var completedIndexes []int

		for range jobs {
			result := <-results

			if result.Err != nil {
				if batchErr == nil {
					batchErr = result.Err
				}
				continue
			}

			completedIndexes = append(completedIndexes, result.Index)
		}

		if len(completedIndexes) > 0 {
			// flush downloaded bytes before recording that they are complete
			if err := output.Sync(); err != nil {
				return fmt.Errorf("sync downloaded chunks: %w", err)
			}

			// only this coordinating goroutine changes the progress flags
			for _, index := range completedIndexes {
				progress.Completed[index] = true
			}

			// preserve successful chunks even if another chunk in this batch failed
			if err := SaveDownloadProgress(progressPath, progress); err != nil {
				return err
			}

			fmt.Printf(
				"Saved progress for %s: %d chunks completed in this batch\n",
				filename,
				len(completedIndexes),
			)
		}

		// return the failure after preserving the successful chunks
		if batchErr != nil {
			return batchErr
		}
		
		// move past the chunks completed by this batch
		start = next
	}

	// store file persistently before reporting success (sync)
	if err := output.Sync(); err != nil {
		return fmt.Errorf("sync output file: %w", err)
	}
	return output.Close()
}

// downloads a file given by a separate peer into a local file
func DownloadFile(address, filename, outputPath string, filesize int64) error {
	// check if filesize is negative
	if filesize < 0 {
		return fmt.Errorf("filsize cannot be negative")
	}

	// create a new file at the outputPath; return an error if the file already exists
	output, err := os.OpenFile(outputPath, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0644)

	// check if the OpenFile succeeded
	if err != nil {
		return fmt.Errorf("Could not create file: %w", err)
	}

	// close the file at the end of this function
	defer output.Close()

	// loop through the entire uploaded file and download all possible chunks
	for start := int64(0); start < filesize; {
		// can request at most 1024 bytes
		length := int64(1024)

		// if the remaining filesize (after removing start) is less than 1024 bytes, make the max length equal to the number of remaining bytes
		if filesize-start < length {
			length = filesize - start
		}

		// end is the end of the requested chunk
		end := start + length

		// download the chunk
		chunk, err := DownloadChunk(address, filename, start, end)

		// check for any errors when downloading the chunk
		if err != nil {
			return fmt.Errorf("Could not download the chunk: %w", err)
		}

		// write the chunk to the file at the chunk's start position within the file (to allow for concurrent writes at different chunks)
		written, err := output.WriteAt(chunk, start)
		if err != nil {
			return fmt.Errorf("Could not write to file: %w", err)
		}

		// make sure all bytes of chunk were written
		if written != len(chunk){
			return fmt.Errorf("Only wrote %d of %d bytes", written, len(chunk))
		}

		fmt.Printf("Downloaded bytes [%d, %d) of %s\n", start, end, filename)

		// make start = end to move up the chunk of the file being downloaded
		start = end
	}

	// close the output file and check if closing worked
	err = output.Close()
	if err != nil {
		return fmt.Errorf("Could not close file: %w", err)
	}

	return nil
}
