package broker

import (
	"pubsub/internal/model"
	"sync"
)

type ReplayBuffer struct {
	buffer []model.Message
	bufferSize int
	writeIndex int
	totalMessagesWritten int
	mutex sync.RWMutex
}

func NewReplayBuffer(bufferSize int) *ReplayBuffer {
	return &ReplayBuffer{
		buffer:               make([]model.Message, bufferSize),
		bufferSize:           bufferSize,
		writeIndex:           0,
		totalMessagesWritten: 0,
	}
}

func (replayBuffer *ReplayBuffer) AddMessage(message model.Message) {
	replayBuffer.mutex.Lock()
	defer replayBuffer.mutex.Unlock()
	replayBuffer.buffer[replayBuffer.writeIndex] = message
	replayBuffer.writeIndex = (replayBuffer.writeIndex + 1) % replayBuffer.bufferSize
	replayBuffer.totalMessagesWritten++
}

func (replayBuffer *ReplayBuffer) GetLastNMessages(requestedCount int) []model.Message {
	replayBuffer.mutex.RLock()
	defer replayBuffer.mutex.RUnlock()
	availableMessageCount := replayBuffer.totalMessagesWritten
	if availableMessageCount > replayBuffer.bufferSize {
		availableMessageCount = replayBuffer.bufferSize
	}
	messagesToReturn := requestedCount
	if messagesToReturn > availableMessageCount {
		messagesToReturn = availableMessageCount
	}
	if messagesToReturn <= 0 {
		return []model.Message{}
	}

	result := make([]model.Message, messagesToReturn)

	var startReadIndex int
	if replayBuffer.totalMessagesWritten < replayBuffer.bufferSize {
		startReadIndex = replayBuffer.writeIndex - messagesToReturn
		if startReadIndex < 0 {
			startReadIndex = 0
		}
	} else {
		startReadIndex = (replayBuffer.writeIndex - messagesToReturn + replayBuffer.bufferSize) % replayBuffer.bufferSize
	}

	for i := 0; i < messagesToReturn; i++ {
		sourceIndex := (startReadIndex + i) % replayBuffer.bufferSize
		result[i] = replayBuffer.buffer[sourceIndex]
	}

	return result
}

func (replayBuffer *ReplayBuffer) GetMessageCount() int {
	replayBuffer.mutex.RLock()
	defer replayBuffer.mutex.RUnlock()

	if replayBuffer.totalMessagesWritten > replayBuffer.bufferSize {
		return replayBuffer.bufferSize
	}
	return replayBuffer.totalMessagesWritten
}

func (replayBuffer *ReplayBuffer) Clear() {
	replayBuffer.mutex.Lock()
	defer replayBuffer.mutex.Unlock()

	replayBuffer.buffer = make([]model.Message, replayBuffer.bufferSize)
	replayBuffer.writeIndex = 0
	replayBuffer.totalMessagesWritten = 0
}
