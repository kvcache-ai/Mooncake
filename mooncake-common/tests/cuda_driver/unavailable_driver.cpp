// An unresolved data symbol makes dlopen fail after selecting this library.
// Some loaders skip a malformed file and try the next driver on the path.
extern int mooncake_test_missing_cuda_dependency;
int* mooncake_test_cuda_dependency = &mooncake_test_missing_cuda_dependency;
