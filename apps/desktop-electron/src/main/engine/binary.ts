export function findEngineBinary(
	candidates: string[],
	exists: (p: string) => boolean,
): string | null {
	return candidates.find((c) => c && exists(c)) ?? null;
}

export interface EnginePorts {
	http: number;
	flight: number;
	es: number;
}

export interface EngineArgsOpts {
	dataDir: string;
	ports: EnginePorts;
}

export function engineArgs({ dataDir, ports }: EngineArgsOpts): string[] {
	return [
		"dev",
		"--data-dir",
		dataDir,
		"--listen",
		`127.0.0.1:${ports.http}`,
		"--flight-sql-listen",
		`127.0.0.1:${ports.flight}`,
		"--es-listen",
		`127.0.0.1:${ports.es}`,
		"--no-qdrant",
	];
}
