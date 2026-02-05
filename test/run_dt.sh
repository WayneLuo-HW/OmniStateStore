#!/bin/bash

CURRENT_PATH=$(cd "$(dirname "$0")"; pwd)
cd "${CURRENT_PATH:?}"

main()
{
  rm -rf ../../build/test/llt/;
  bash ../../scripts/build.sh -t debug --ut;
  cd ../../build/test/llt/;
  ./bss_ut --args= "--gtest_output=xml:report.xml";
  cd ../build;
  mkdir -p gcovr_report;
  pwd;
  lcov --d ../.. --c --output-file ../build/test.info --rc lcov_branch_coverage=1;
  lcov -r ../build/test.info "*/home/huawei/*" "*/7.3.0/*" "*/build/*" "*/buildtools/*" "*/3rdparty/*" "*/test/llt/*" "*generated.h" -output-file ../build/coverage.info --rc lcov_branch_coverage=1;
  genhtml -o ../build/gcovr_report ../build/coverage.info --show-details --legend --rc lcov_branch_coverage=1;
  echo "done"
}

main