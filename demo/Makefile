.PHONY: run test data cache

run:
	python3 server.py

test:
	python3 -m unittest discover -s tests -v

data:
	python3 build_synthetic.py

cache:
	python3 build_cached_results.py
