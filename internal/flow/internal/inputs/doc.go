// Package inputs holds the engine's own inputs (design-flow "核心数据结构",
// row 引擎自己的输入): their stored form in flow_inputs, and the journal that
// adds one in the caller's transaction and wakes the processing line that
// handles it once that transaction has committed.
//
// Every payload but a control's is stored as the encoding/json form of its
// core payload type, so any writer that marshals the payload that way stores
// what Decode reads back.
package inputs
