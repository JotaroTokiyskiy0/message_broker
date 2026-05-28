package broker

// Псевдонимы для удобства импорта в слоях выше.
// Основные типы определены в internal/model.
import "github.com/pavel-polunin/message-broker/internal/model"

type (
	DestType = model.DestType
	Message  = model.Message
)

const (
	DestQueue = model.DestQueue
	DestTopic = model.DestTopic
)
