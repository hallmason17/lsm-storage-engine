#include <gtest/gtest.h>

#include "TestUtil.h"
#include "Wal.h"

using namespace lsm;

class WalTest : public ::testing::Test {
 protected:
  std::filesystem::path test_path_ = "test_wal.log";
  lsm::test::TempDir temp_dir_;
};

TEST_F(WalTest, ConstructorCreatesFile) {
  {
    Wal wal(test_path_);
  }
  EXPECT_TRUE(std::filesystem::exists(test_path_));
}

TEST_F(WalTest, PathReturnsCorrectPath) {
  Wal wal(test_path_);
  EXPECT_EQ(wal.path(), test_path_);
}

TEST_F(WalTest, MoveConstructAndAssign) {
  Wal wal1(test_path_);
  ASSERT_TRUE(wal1.write("k1", "v1").has_value());

  Wal wal2(std::move(wal1));
  ASSERT_TRUE(wal2.write("k2", "v2", true).has_value());

  std::filesystem::path second_path = "test_wal_2.log";
  Wal wal3(second_path);
  wal3 = std::move(wal2);
  ASSERT_TRUE(wal3.write("k3", "v3", true).has_value());
  EXPECT_EQ(wal3.path(), test_path_);
}
