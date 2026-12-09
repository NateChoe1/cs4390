package peer

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
)

// records which chunks of a file have finished downloading
type DownloadProgress struct{
	Filename string // name of the file
	Filesize int64 // size of the file
	ChunkSize int64 // size of the chunk
	Completed []bool // list of completed chunk(s)
}

// creates an EMPTY progress record for a new download
func NewDownloadProgress(filename string, filesize int64) (*DownloadProgress, error){
	// check if filesize is negative
	if filesize < 0{
		return nil, fmt.Errorf("filesize cannot be negative")
	}

	// use the same chunk size as the downloader
	chunkSize := int64(1024)

	// count full chunks and add one if a smaller final chunk is needed
	numChunks := filesize / chunkSize
	if filesize%chunkSize != 0 {
		numChunks++
	}

	// create one completion flag per chunk; all flags start as false
	return &DownloadProgress{
		Filename:  filename,
		Filesize:  filesize,
		ChunkSize: chunkSize,
		Completed: make([]bool, numChunks),
	}, nil
}

// saves progress record without replacing old one until writing succeeds
func SaveDownloadProgress(path string, progress *DownloadProgress) error{
	// convert the struct into readable JSON
	data, err := json.MarshalIndent(progress, "", "  ")
	if err != nil {
		return fmt.Errorf("encode progress: %w", err)
	}
	
	// create a temporary file in the same directory as the progress file
	temp, err := os.CreateTemp(filepath.Dir(path), ".progress-*.tmp")
	if err != nil {
		return fmt.Errorf("create temporary progress file: %w", err)
	}

	// close the temporary file and remove it if an error leaves it behind
	defer temp.Close()
	defer os.Remove(temp.Name())

	// write the JSON into the temporary file
	if _, err := temp.Write(data); err != nil {
		return fmt.Errorf("write progress: %w", err)
	}

	// flush the progress data to storage before replacing the old record
	if err := temp.Sync(); err != nil {
		return fmt.Errorf("sync progress: %w", err)
	}

	// close the temporary file before renaming it
	if err := temp.Close(); err != nil {
		return fmt.Errorf("close progress file: %w", err)
	}

	// replace the progress file with the fully written temporary file
	if err := os.Rename(temp.Name(), path); err != nil {
		return fmt.Errorf("replace progress file: %w", err)
	}

	return nil
}

// loads an already saved DownloadProgress and checks the layout is valid
func LoadDownloadProgress(path string) (*DownloadProgress, error){
	// read the saved JSON file
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read progress: %w", err)
	}

	// convert the JSON back into a DownloadProgress struct
	var progress DownloadProgress
	if err := json.Unmarshal(data, &progress); err != nil {
		return nil, fmt.Errorf("decode progress: %w", err)
	}

	// reject invalid metadata before using it to calculate chunk positions
	if progress.Filename == "" ||
		progress.Filesize < 0 ||
		progress.ChunkSize != 1024 {
		return nil, fmt.Errorf("invalid progress metadata")
	}

	// calculate how many completion flags this file should have
	expectedChunks := progress.Filesize / progress.ChunkSize
	if progress.Filesize%progress.ChunkSize != 0 {
		expectedChunks++
	}

	// reject a record whose flags do not match the file size
	if int64(len(progress.Completed)) != expectedChunks {
		return nil, fmt.Errorf("progress chunk count does not match file size")
	}

	return &progress, nil
}