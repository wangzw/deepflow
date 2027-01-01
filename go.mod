module github.com/wangzw/deepflow

go 1.27.4

require (
	github.com/vislake/speed/pkg v0.0.0 // indirect
	golang.org/x/sys v0.51.0 // indirect
)

replace github.com/vislake/speed/pkg => github.com/wangzw/speed/pkg v0.0.0-20270101014244-e4ff844c2f96

tool (
	github.com/vislake/speed/pkg/credential/helper
	github.com/vislake/speed/pkg/sandbox/supervisor
)
