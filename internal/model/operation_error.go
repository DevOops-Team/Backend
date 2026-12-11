package model

// OperationError is a public diagnostic, never evidence authorizing recovery.
type OperationError struct {
	SchemaVersion    int             `json:"schemaVersion"`
	RecordedAt       int64           `json:"recordedAt"`
	Stage            string          `json:"stage"`
	StageLabel       string          `json:"stageLabel"`
	ExceptionType    string          `json:"exceptionType"`
	Message          string          `json:"message"`
	HTTPStatus       int             `json:"httpStatus,omitempty"`
	ServiceErrorCode string          `json:"serviceErrorCode,omitempty"`
	CallPath         []ErrorLocation `json:"callPath,omitempty"`
	FailureLocation  *ErrorLocation  `json:"failureLocation,omitempty"`
}
type ErrorLocation struct {
	File     string `json:"file"`
	Function string `json:"function"`
	Line     int    `json:"line"`
}
