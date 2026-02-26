package hkvc

import (
	"path"
	"strings"
	"sync"
)

// Entry represents a node in our hierarchical structure
// It can be either a directory or a key-value pair
type Entry struct {
	Name        string
	IsDirectory bool
	Value       string
	Children    map[string]*Entry
	Version     uint64
	GroupID     int
	Tags        []string
	mu          sync.RWMutex
}

// KVStore is the underlying data structure for the HKVC participant.
// It is a key-value store that is organized as files and directories.
type KVStore struct {
	root      *Entry
	groupDirs map[int][]string
	mu        sync.RWMutex
}

// NewKVStore creates a new KVStore
func NewKVStore() *KVStore {
	root := &Entry{
		Name:        "/",
		IsDirectory: true,
		Children:    make(map[string]*Entry),
		Version:     0,
	}

	return &KVStore{
		root:      root,
		groupDirs: make(map[int][]string),
	}
}

// splitPath splits a path into its components
func splitPath(dirPath string) []string {
	if dirPath == "/" {
		return []string{}
	}

	if !strings.HasPrefix(dirPath, "/") {
		dirPath = "/" + dirPath
	}

	dirPath = strings.TrimSuffix(dirPath, "/")

	parts := strings.Split(dirPath, "/")
	return parts[1:]
}

// getEntry returns the Entry at the specified path
// Returns the entry and a boolean indicating if it was found
func (kv *KVStore) getEntry(dirPath string) (*Entry, bool) {
	parts := splitPath(dirPath)

	curr := kv.root

	for _, part := range parts {
		curr.mu.RLock()
		child, exists := curr.Children[part]
		curr.mu.RUnlock()

		if !exists {
			return nil, false
		}
		curr = child
	}

	return curr, true
}

// getParentEntry returns the parent entry of the specified path
// and the final component of the path
func (kv *KVStore) getParentEntry(dirPath string) (*Entry, string, bool) {
	parts := splitPath(dirPath)

	if len(parts) == 0 {
		// root directory
		return nil, "", false
	}

	parentParts := parts[:len(parts)-1]
	finalComponent := parts[len(parts)-1]

	parentPath := "/"
	if len(parentParts) > 0 {
		parentPath = "/" + strings.Join(parentParts, "/")
	}

	parent, found := kv.getEntry(parentPath)
	return parent, finalComponent, found
}

// CreateDirectory creates a new directory at the specified path
// Returns true if successful, false if the directory already exists
// or if its parent directory doesn't exist
func (kv *KVStore) CreateDirectory(dirPath string, groupID int) bool {
	kv.mu.Lock()
	defer kv.mu.Unlock()

	// Handle root directory specially
	if dirPath == "/" {
		// If root already exists, just update its groupID
		if kv.root != nil {
			kv.root.GroupID = groupID

			// Make sure it's in the groupDirs map
			kv.groupDirs[groupID] = append(kv.groupDirs[groupID], "/")

			return true
		}

		// Otherwise create it
		kv.root = &Entry{
			Name:        "/",
			IsDirectory: true,
			Children:    make(map[string]*Entry),
			Version:     1,
			GroupID:     groupID,
		}

		kv.groupDirs[groupID] = append(kv.groupDirs[groupID], "/")
		return true
	}

	parent, dirName, found := kv.getParentEntry(dirPath)
	if !found || !parent.IsDirectory {
		return false
	}

	parent.mu.Lock()
	defer parent.mu.Unlock()

	if _, exists := parent.Children[dirName]; exists {
		return false
	}

	newDir := &Entry{
		Name:        dirName,
		IsDirectory: true,
		Children:    make(map[string]*Entry),
		Version:     1,
		GroupID:     groupID,
	}

	parent.Children[dirName] = newDir

	kv.groupDirs[groupID] = append(kv.groupDirs[groupID], dirPath)

	return true
}

// List returns a list of keys or subdirectories in the specified directory
func (kv *KVStore) List(dirPath string) ([]string, bool) {
	entry, found := kv.getEntry(dirPath)
	if !found || !entry.IsDirectory {
		return nil, false
	}

	entry.mu.RLock()
	defer entry.mu.RUnlock()

	// Even if there are no children, still return an empty slice (not nil)
	result := make([]string, 0, len(entry.Children))
	for name := range entry.Children {
		result = append(result, name)
	}

	return result, true
}

// Get retrieves the value for a key in the specified directory
func (kv *KVStore) Get(dirPath string, key string) (string, bool) {
	dirEntry, found := kv.getEntry(dirPath)
	if !found || !dirEntry.IsDirectory {
		return "", false
	}

	dirEntry.mu.RLock()
	keyEntry, exists := dirEntry.Children[key]
	dirEntry.mu.RUnlock()

	if !exists || keyEntry.IsDirectory {
		return "", false
	}

	keyEntry.mu.RLock()
	defer keyEntry.mu.RUnlock()
	return keyEntry.Value, true
}

// Set sets the value for a key in the specified directory
// Returns true if successful, false if the directory doesn't exist
// or if the key already exists as a directory
func (kv *KVStore) Set(dirPath string, key string, value string) bool {
	dirEntry, found := kv.getEntry(dirPath)
	if !found || !dirEntry.IsDirectory {
		return false
	}

	dirEntry.mu.Lock()
	defer dirEntry.mu.Unlock()

	keyEntry, exists := dirEntry.Children[key]
	if exists {
		if keyEntry.IsDirectory {
			return false
		}

		keyEntry.mu.Lock()
		keyEntry.Value = value
		keyEntry.Version++
		keyEntry.mu.Unlock()
	} else {
		dirEntry.Children[key] = &Entry{
			Name:        key,
			IsDirectory: false,
			Value:       value,
			Version:     1,
			GroupID:     dirEntry.GroupID,
		}
	}

	return true
}

// Create creates a new key-value pair in the specified directory
// Returns true if successful, false if the directory doesn't exist
// or if the key already exists
func (kv *KVStore) Create(dirPath string, key string, value string) bool {
	dirEntry, found := kv.getEntry(dirPath)
	if !found || !dirEntry.IsDirectory {
		return false
	}

	dirEntry.mu.Lock()
	defer dirEntry.mu.Unlock()

	if _, exists := dirEntry.Children[key]; exists {
		return false
	}

	dirEntry.Children[key] = &Entry{
		Name:        key,
		IsDirectory: false,
		Value:       value,
		Version:     1,
		GroupID:     dirEntry.GroupID,
	}

	return true
}

// Delete removes a key or empty directory from the specified directory
// Returns true if successful, false if the entry doesn't exist
// or if trying to delete a non-empty directory
func (kv *KVStore) Delete(dirPath string, key string) bool {
	dirEntry, found := kv.getEntry(dirPath)
	if !found || !dirEntry.IsDirectory {
		return false
	}

	dirEntry.mu.Lock()
	defer dirEntry.mu.Unlock()

	keyEntry, exists := dirEntry.Children[key]
	if !exists {
		return false
	}

	if keyEntry.IsDirectory {
		keyEntry.mu.RLock()
		keyEntry.mu.RUnlock()

		kv.mu.Lock()
		fullPath := path.Join(dirPath, key)
		groupID := keyEntry.GroupID
		dirs := kv.groupDirs[groupID]
		for i, dir := range dirs {
			if dir == fullPath {
				kv.groupDirs[groupID] = append(dirs[:i], dirs[i+1:]...)
				break
			}
		}
		kv.mu.Unlock()
	}

	delete(dirEntry.Children, key)
	return true
}

// GetMetadata returns metadata for a key or directory
func (kv *KVStore) GetMetadata(dirPath string, key string) (*MetadataResponse, bool) {
	dirEntry, found := kv.getEntry(dirPath)
	if !found || !dirEntry.IsDirectory {
		return nil, false
	}

	dirEntry.mu.RLock()
	entry, exists := dirEntry.Children[key]
	dirEntry.mu.RUnlock()

	if !exists {
		return nil, false
	}

	entry.mu.RLock()
	defer entry.mu.RUnlock()

	var size int
	if entry.IsDirectory {
		size = len(entry.Children)
	} else {
		size = len(entry.Value)
	}

	return &MetadataResponse{
		Directory:   dirPath,
		Key:         key,
		IsDirectory: entry.IsDirectory,
		Size:        size,
		Version:     entry.Version,
		Tags:        entry.Tags,
	}, true
}

// GetDirectoryGroup returns the groupID for a directory
func (kv *KVStore) GetDirectoryGroup(dirPath string) (int, bool) {
	entry, found := kv.getEntry(dirPath)
	if !found || !entry.IsDirectory {
		return -1, false
	}

	return entry.GroupID, true
}

// AddTag adds a tag to a key or directory
func (kv *KVStore) AddTag(dirPath string, key string, tag string) bool {
	dirEntry, found := kv.getEntry(dirPath)
	if !found || !dirEntry.IsDirectory {
		return false
	}

	dirEntry.mu.RLock()
	entry, exists := dirEntry.Children[key]
	dirEntry.mu.RUnlock()

	if !exists {
		return false
	}

	entry.mu.Lock()
	defer entry.mu.Unlock()

	for _, t := range entry.Tags {
		if t == tag {
			return true // Tag already exists
		}
	}

	// Add tag
	entry.Tags = append(entry.Tags, tag)
	return true
}

// RemoveTag removes a tag from a key or directory
func (kv *KVStore) RemoveTag(dirPath string, key string, tag string) bool {
	dirEntry, found := kv.getEntry(dirPath)
	if !found || !dirEntry.IsDirectory {
		return false
	}

	dirEntry.mu.RLock()
	entry, exists := dirEntry.Children[key]
	dirEntry.mu.RUnlock()

	if !exists {
		return false
	}

	entry.mu.Lock()
	defer entry.mu.Unlock()

	// Find and remove tag
	for i, t := range entry.Tags {
		if t == tag {
			entry.Tags = append(entry.Tags[:i], entry.Tags[i+1:]...)
			return true
		}
	}

	return false // Tag not found
}

// GetGroupDirectories returns all directories managed by a specific group
func (kv *KVStore) GetGroupDirectories(groupID int) []string {
	kv.mu.RLock()
	defer kv.mu.RUnlock()

	dirs, exists := kv.groupDirs[groupID]
	if !exists {
		return []string{}
	}

	// Return a copy here
	result := make([]string, len(dirs))
	copy(result, dirs)

	return result
}

// IsDirectoryInGroup checks if a directory is managed by a specific group
func (kv *KVStore) IsDirectoryInGroup(dirPath string, groupID int) bool {
	for _, dir := range kv.GetGroupDirectories(groupID) {
		if dir == dirPath {
			return true
		}
	}
	return false
}

// DirectoryExists checks if a directory exists
func (kv *KVStore) DirectoryExists(dirPath string) bool {
	entry, found := kv.getEntry(dirPath)
	return found && entry.IsDirectory
}

// KeyExists checks if a key exists in a directory
func (kv *KVStore) KeyExists(dirPath string, key string) bool {
	dirEntry, found := kv.getEntry(dirPath)
	if !found || !dirEntry.IsDirectory {
		return false
	}

	dirEntry.mu.RLock()
	defer dirEntry.mu.RUnlock()

	_, exists := dirEntry.Children[key]
	return exists
}

// CheckPathStatus checks if a path exists and if it's a directory
// Returns (exists, isDirectory) where:
// - exists = true if the path exists, false otherwise
// - isDirectory = true if the path is a directory, false if it's a key
func (kv *KVStore) CheckPathStatus(filepath string) (bool, bool) {
	if filepath == "/" {
		return kv.root != nil, true
	}

	entry, found := kv.getEntry(filepath)
	if !found {
		return false, false
	}

	return true, entry.IsDirectory
}
