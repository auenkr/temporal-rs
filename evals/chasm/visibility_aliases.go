// Run from the pinned Go module to read the actual frontend registrations.
package main

import (
	"fmt"

	"go.temporal.io/server/chasm"
	"go.temporal.io/server/chasm/lib/activity"
	"go.temporal.io/server/chasm/lib/nexusoperation"
	"go.temporal.io/server/chasm/lib/scheduler"
)

func main() {
	for _, item := range []struct {
		lib chasm.Library
		id  uint32
	}{
		{activity.NewNilLibrary(), activity.ArchetypeID},
		{nexusoperation.NewNilLibrary(), nexusoperation.ArchetypeID},
		{scheduler.NewNilLibrary(), uint32(chasm.SchedulerArchetypeID)},
	} {
		mapper := item.lib.Components()[0].SearchAttributesMapper()
		for _, name := range []string{"ActivityId", "OperationId", "ScheduleId", "ActivityType", "Endpoint", "ScheduleNextActionTime"} {
			for _, alias := range []string{name, "Temporal" + name} {
				field, err := mapper.Field(alias)
				if err != nil {
					field = "-"
				}
				fmt.Printf("%d %s %s\n", item.id, alias, field)
			}
		}
	}
}
