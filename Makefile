.PHONY: run demo test bench build clean

run:
	mix run --no-halt

demo:
	PULSEMQ_DEMO=1 mix run --no-halt

test:
	mix test

bench:
	mix run -e 'PulseMQ.Benchmark.run()'

build:
	mix compile --warnings-as-errors && mix escript.build

clean:
	rm -rf _build data pulsemq erl_crash.dump
