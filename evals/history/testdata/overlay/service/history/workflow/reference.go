package workflow

// ApproximateSize is the size without buffered events.
func (ms *MutableStateImpl) ApproximateSize() int { return ms.approximateSize }
