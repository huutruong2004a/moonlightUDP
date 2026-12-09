interface WebTransportOptions {
    congestionControl?: "default" | "throughput" | "low-latency";
}

interface WebTransportStats {
    readonly rtt?: number;
    readonly minRtt?: number;
    readonly smoothedRtt?: number;
    readonly rttVariation?: number;
}

interface WebTransport {
    getStats?(): Promise<WebTransportStats>;
}
