//go:build migrationpoll

package migration

// Read only the pinned routing options. Do not instantiate real dependencies.
func EvalMigrationRoutes() (string, string, string) {
	return (&replicationWorkerComponent{}).DedicatedActivityWorkerOptions().TaskQueue,
		(&shardedWorkerComponent{}).DedicatedActivityWorkerOptions().TaskQueue,
		shardedActivityPrefix
}
