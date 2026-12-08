package scripts

import (
	"context"
	"fmt"
)

func fmtSprintf(format string, args ...any) string { return fmt.Sprintf(format, args...) }

func t0Ctx() context.Context { return context.Background() }
