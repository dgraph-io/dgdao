set positional-arguments

test *args:
    go test -short -race "$@" ./...

test-integration:
    DGDAO_ROLLBACK_TESTS="TestTxnRollback TestBoundUpsertConflict TestTxnDeleteQuery TestMutationRequest" bash dgtest/run.sh

build:
    go build ./...

vet:
    go vet ./...
