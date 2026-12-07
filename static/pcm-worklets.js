// 1. Mic Capture Worklet: downsamples browser AudioContext rate -> 16kHz Int16 PCM
class PcmRecorderProcessor extends AudioWorkletProcessor {
    constructor() {
        super();
        this._buffer = [];
        this._ratio = sampleRate / 16000;
        this._phase = 0;
    }

    process(inputs) {
        const input = inputs[0]?.[0];
        if (!input) return true;

        let pos = this._phase;
        while (pos < input.length) {
            const s = Math.max(-1, Math.min(1, input[Math.floor(pos)]));
            this._buffer.push(s < 0 ? s * 0x8000 : s * 0x7fff);
            pos += this._ratio;
        }
        this._phase = pos - input.length;

        if (this._buffer.length >= 640) {
            const chunk = new Int16Array(this._buffer.splice(0, 640));
            this.port.postMessage(chunk.buffer, [chunk.buffer]);
        }
        return true;
    }
}

// 2. Playback Ring-Buffer Worklet: plays 24kHz Int16 PCM with <5ms instant barge-in flush
class PcmPlayerProcessor extends AudioWorkletProcessor {
    constructor() {
        super();
        this._queue = [];
        this._offset = 0;
        this.port.onmessage = (event) => {
            if (event.data === "CLEAR") {
                this._queue = [];
                this._offset = 0;
            } else {
                this._queue.push(new Int16Array(event.data));
            }
        };
    }

    process(_inputs, outputs) {
        const out = outputs[0][0];
        let i = 0;
        while (i < out.length) {
            if (this._queue.length === 0) {
                out[i++] = 0;
                continue;
            }
            const head = this._queue[0];
            out[i++] = head[this._offset++] / 32768.0;
            if (this._offset >= head.length) {
                this._queue.shift();
                this._offset = 0;
            }
        }
        return true;
    }
}

registerProcessor("pcm-recorder-processor", PcmRecorderProcessor);
registerProcessor("pcm-player-processor", PcmPlayerProcessor);