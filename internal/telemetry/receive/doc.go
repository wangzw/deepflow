// Package receive decodes the OTLP logs requests of sessions, keeps the events telemetry stores and offers them to the queue. It never touches the database.
//
// The body of a request is decoded as LogsData of the OTLP protobuf types,
// which has the field layout of ExportLogsServiceRequest without linking the
// gRPC service code. decodeRequest is the entry the handler uses: it returns
// the whitelisted events of a body in order, and the number of whitelisted
// records dropped for having no valid sequence, or an error when the body does
// not decode. Only the whitelisted attributes of api_request, api_error and
// tool_result records are read; resource attributes are not read at all.
package receive
