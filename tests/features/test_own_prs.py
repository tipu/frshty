import subprocess
from datetime import datetime, timezone, timedelta
from unittest.mock import patch, MagicMock

import pytest

import core.branch_sync as branch_sync
import core.comments as comments
import core.git_util as git_util
import core.db as db
import core.state as state
from features import own_prs
from tests.conftest import make_pr, make_comment


class TestCheckStale:
    def test_stale_pr_emits(self):
        pr = make_pr(created_on="2020-01-01T00:00:00Z")
        seen = {}
        with patch("features.own_prs.log.emit") as mock_emit:
            own_prs._check_stale(pr, seen, "http://base")
        mock_emit.assert_called_once()
        assert seen["stale_notified"] is True

    def test_already_notified_skips(self):
        pr = make_pr(created_on="2020-01-01T00:00:00Z")
        seen = {"stale_notified": True}
        with patch("features.own_prs.log.emit") as mock_emit:
            own_prs._check_stale(pr, seen, "http://base")
        mock_emit.assert_not_called()

    def test_recent_pr_skips(self):
        recent = (datetime.now(timezone.utc) - timedelta(hours=1)).isoformat()
        pr = make_pr(created_on=recent)
        seen = {}
        with patch("features.own_prs.log.emit") as mock_emit:
            own_prs._check_stale(pr, seen, "http://base")
        mock_emit.assert_not_called()


class TestCheckCi:
    def test_no_failing_clears_sha(self):
        platform = MagicMock()
        platform.get_pr_checks.return_value = [{"state": "SUCCESS", "name": "build"}]
        pr = make_pr()
        seen = {"ci_fix_sha": "abc"}
        config = {"_state_dir": "/tmp"}
        own_prs._check_ci(config, platform, pr, seen, "http://base")
        assert "ci_fix_sha" not in seen

    def test_skips_when_head_unchanged(self, tmp_path):
        platform = MagicMock()
        platform.get_pr_checks.return_value = [{"state": "FAILED", "name": "lint"}]
        pr = make_pr()
        seen = {"ci_fix_sha": "deadbeef"}
        config = {"_state_dir": tmp_path}
        worktree = tmp_path / "wt"
        worktree.mkdir()

        with patch("features.own_prs._ensure_worktree", return_value=worktree), \
             patch("features.own_prs.subprocess.run") as mock_run, \
             patch("features.own_prs.run_claude_code") as mock_cc:
            mock_run.return_value = MagicMock(returncode=0, stdout="deadbeef\n")
            own_prs._check_ci(config, platform, pr, seen, "http://base")
        mock_cc.assert_not_called()

    def test_no_push_when_claude_fails(self, tmp_path):
        platform = MagicMock()
        platform.get_pr_checks.return_value = [{"state": "FAILED", "name": "lint"}]
        pr = make_pr()
        seen = {}
        config = {"_state_dir": tmp_path}
        worktree = tmp_path / "wt"
        worktree.mkdir()

        with patch("features.own_prs._ensure_worktree", return_value=worktree), \
             patch("features.own_prs.subprocess.run") as mock_run, \
             patch("features.own_prs.run_claude_code", return_value=None):
            mock_run.return_value = MagicMock(returncode=0, stdout=b"abc123\n")
            own_prs._check_ci(config, platform, pr, seen, "http://base")
        platform.push_branch.assert_not_called()


class TestCheckBaseFresh:
    def _cfg(self, enabled=True):
        return {"_state_dir": "/tmp", "pr": {"auto_update_branch": enabled},
                "workspace": {"repos": [], "base_branch": "main"}}

    def test_disabled_flag_noop(self):
        platform = MagicMock()
        with patch("features.own_prs.branch_sync.sync_branch_with_base") as mock_sync:
            own_prs._check_base_fresh(self._cfg(enabled=False), platform, make_pr(), {}, "http://base")
        mock_sync.assert_not_called()

    def test_ticket_pr_behind_base_syncs_without_the_flag(self, tmp_state):
        pr = make_pr()
        state.save("tickets", {"PROJ-1": {"prs": [{"repo": pr["repo"], "id": pr["id"],
                                                   "merge_behind_base": True}]}})
        with patch("features.own_prs.branch_sync.sync_branch_with_base",
                   return_value={"result": "skip"}) as mock_sync, \
             patch("features.own_prs._repo_path_for", return_value="/repo"):
            own_prs._check_base_fresh(self._cfg(enabled=False), MagicMock(), pr, {}, "http://base",
                                      ticket_key="PROJ-1")
        mock_sync.assert_called_once()

    def test_ticket_pr_not_behind_stays_put_without_the_flag(self, tmp_state):
        pr = make_pr()
        state.save("tickets", {"PROJ-1": {"prs": [{"repo": pr["repo"], "id": pr["id"]}]}})
        with patch("features.own_prs.branch_sync.sync_branch_with_base") as mock_sync:
            own_prs._check_base_fresh(self._cfg(enabled=False), MagicMock(), pr, {}, "http://base",
                                      ticket_key="PROJ-1")
        mock_sync.assert_not_called()

    def test_synced_logs_and_clears_ci_sha(self):
        platform = MagicMock()
        seen = {"ci_fix_sha": "old", "ci_unrelated_sha": "old"}
        with patch("features.own_prs.branch_sync.sync_branch_with_base",
                   return_value={"result": "synced", "base": "main"}), \
             patch("features.own_prs._repo_path_for", return_value="/repo"), \
             patch("features.own_prs.log.emit") as mock_emit:
            own_prs._check_base_fresh(self._cfg(), platform, make_pr(), seen, "http://base")
        assert "ci_fix_sha" not in seen and "ci_unrelated_sha" not in seen
        assert any(c.args[0] == "pr_base_synced" for c in mock_emit.call_args_list)

    def test_capped_merge_failure_logs(self):
        platform = MagicMock()
        with patch("features.own_prs.branch_sync.sync_branch_with_base",
                   return_value={"result": "merge_failed", "error": "boom", "attempts": 2, "capped": True}), \
             patch("features.own_prs._repo_path_for", return_value="/repo"), \
             patch("features.own_prs.log.emit") as mock_emit:
            own_prs._check_base_fresh(self._cfg(), platform, make_pr(), {}, "http://base")
        assert any(c.args[0] == "pr_base_sync_failed" for c in mock_emit.call_args_list)

    def test_skip_result_no_log(self):
        platform = MagicMock()
        with patch("features.own_prs.branch_sync.sync_branch_with_base", return_value={"result": "skip"}), \
             patch("features.own_prs._repo_path_for", return_value="/repo"), \
             patch("features.own_prs.log.emit") as mock_emit:
            own_prs._check_base_fresh(self._cfg(), platform, make_pr(), {}, "http://base")
        assert not any("base_sync" in str(c.args[0]) for c in mock_emit.call_args_list)


class TestCheckComments:
    def test_no_new_comments_noop(self):
        platform = MagicMock()
        platform.get_pr_comments.return_value = []
        pr = make_pr()
        config = {"bitbucket": {"user_account_id": "me"}}
        with patch("features.own_prs.comments") as mock_comments:
            mock_comments.has_comment_state.return_value = False
            mock_comments.fetch_and_detect_comments.return_value = {"new": [], "edited": []}
            mock_comments.get_unprocessed_comments.return_value = []
            mock_comments.get_deferred_comments.return_value = []
            own_prs._check_comments(config, "test", platform, pr, "http://base")
        platform.push_branch.assert_not_called()

    def test_actionable_comment_defers_and_starts_window(self, tmp_path):
        platform = MagicMock()
        comment = make_comment(id=10, author_id="reviewer1", body="Fix this function")
        platform.get_pr_comments.return_value = [comment]
        pr = make_pr()
        config = {"_state_dir": tmp_path, "bitbucket": {"user_account_id": "me"}, "workspace": {"repos": []}}
        seen = {}

        with patch("features.own_prs.comments") as mock_comments, \
             patch("features.own_prs.run_balanced", return_value='{"results": [{"id": 0, "actionable": true, "reason": "clear"}]}'), \
             patch("features.own_prs.q.enqueue_job") as mock_enqueue, \
             patch("features.own_prs.log"):
            mock_comments.fetch_and_detect_comments.return_value = {"new": [comment], "edited": []}
            mock_comments.get_unprocessed_comments.return_value = []
            mock_comments.get_deferred_comments.return_value = [
                {"comment_id": "10", "state": "deferred", "error_count": 0, "last_checked_at": None},
            ]
            own_prs._check_comments(config, "test", platform, pr, "http://base", seen=seen)
        mock_comments.mark_comment_deferred.assert_called_once()
        assert mock_comments.mark_comment_deferred.call_args[0][3] == "10"
        mock_enqueue.assert_not_called()
        assert datetime.fromisoformat(seen["fix_deadline"]) > datetime.now(timezone.utc)
        platform.push_branch.assert_not_called()

    def test_new_review_body_source_baselines_old_but_processes_recent(self, tmp_path):
        platform = MagicMock()
        old = make_comment(
            id=10,
            author_id="reviewer1",
            body="Old general feedback",
            created_at=(datetime.now(timezone.utc) - timedelta(days=3)).isoformat(),
            comment_kind="review_body",
            resolvable=False,
        )
        recent = make_comment(
            id=11,
            author_id="reviewer1",
            body="Add the missing fingerprint",
            created_at=(datetime.now(timezone.utc) - timedelta(hours=1)).isoformat(),
            comment_kind="review_body",
            resolvable=False,
        )
        platform.get_pr_comments.return_value = [old, recent]
        pr = make_pr()
        config = {"_state_dir": tmp_path, "bitbucket": {"user_account_id": "me"}, "workspace": {"repos": []}}
        seen = {}

        with patch("features.own_prs.comments") as mock_comments, \
             patch("features.own_prs.run_balanced", return_value='{"results": [{"id": 0, "actionable": true, "reason": "clear"}]}'), \
             patch("features.own_prs.q.enqueue_job"), \
             patch("features.own_prs.log"):
            mock_comments.has_comment_state.return_value = True
            mock_comments.fetch_and_detect_comments.return_value = {"new": [old, recent], "edited": []}
            mock_comments.get_unprocessed_comments.return_value = []
            mock_comments.get_deferred_comments.return_value = []
            own_prs._check_comments(config, "test", platform, pr, "http://base", seen=seen)

        mock_comments.mark_comment_seen.assert_called_once()
        assert mock_comments.mark_comment_seen.call_args.args[3] == "10"
        assert mock_comments.mark_comment_deferred.call_args.args[3] == "11"
        assert seen["review_bodies_baselined"] is True

    def test_new_issue_comment_source_baselines_old_but_processes_recent(self, tmp_path):
        platform = MagicMock()
        old = make_comment(
            id=20,
            author_id="github-actions",
            body="Old bot verdict",
            created_at=(datetime.now(timezone.utc) - timedelta(days=3)).isoformat(),
            comment_kind="issue_comment",
            resolvable=False,
        )
        recent = make_comment(
            id=21,
            author_id="github-actions",
            body="[High] the lint job will fail",
            created_at=(datetime.now(timezone.utc) - timedelta(hours=1)).isoformat(),
            comment_kind="issue_comment",
            resolvable=False,
        )
        platform.get_pr_comments.return_value = [old, recent]
        pr = make_pr()
        config = {"_state_dir": tmp_path, "bitbucket": {"user_account_id": "me"}, "workspace": {"repos": []}}
        seen = {}

        with patch("features.own_prs.comments") as mock_comments, \
             patch("features.own_prs.run_balanced", return_value='{"results": [{"id": 0, "actionable": true, "reason": "clear"}]}'), \
             patch("features.own_prs.q.enqueue_job"), \
             patch("features.own_prs.log"):
            mock_comments.has_comment_state.return_value = True
            mock_comments.fetch_and_detect_comments.return_value = {"new": [old, recent], "edited": []}
            mock_comments.get_unprocessed_comments.return_value = []
            mock_comments.get_deferred_comments.return_value = []
            own_prs._check_comments(config, "test", platform, pr, "http://base", seen=seen)

        mock_comments.mark_comment_seen.assert_called_once()
        assert mock_comments.mark_comment_seen.call_args.args[3] == "20"
        assert mock_comments.mark_comment_deferred.call_args.args[3] == "21"
        assert seen["issue_comments_baselined"] is True

    def test_triage_reads_the_whole_bot_review_and_its_severity_rule(self, tmp_path):
        platform = MagicMock()
        body = ("**Claude finished the task** —— [View job](https://example.invalid/run)\n"
                + "- [x] Gather context\n" * 40
                + "**Issue:** [High] A follow-up turn gets the output question instead of a plan")
        review = make_comment(id=22, author_id="github-actions", author_is_bot=True, body=body,
                              created_at=(datetime.now(timezone.utc) - timedelta(hours=1)).isoformat(),
                              comment_kind="issue_comment", resolvable=False, path=None)
        platform.get_pr_comments.return_value = [review]
        pr = make_pr()
        config = {"_state_dir": tmp_path, "bitbucket": {"user_account_id": "me"}, "workspace": {"repos": []}}

        with patch("features.own_prs.comments") as mock_comments, \
             patch("features.own_prs.run_balanced",
                   return_value='{"results": [{"id": 0, "actionable": true, "reason": "High open"}]}') as mock_triage, \
             patch("features.own_prs.q.enqueue_job"), \
             patch("features.own_prs.log"):
            mock_comments.has_comment_state.return_value = True
            mock_comments.answered_comment_ids.return_value = set()
            mock_comments.fetch_and_detect_comments.return_value = {"new": [review], "edited": []}
            mock_comments.get_unprocessed_comments.return_value = []
            mock_comments.get_deferred_comments.return_value = []
            own_prs._check_comments(config, "test", platform, pr, "http://base",
                                    seen={"issue_comments_baselined": True})

        prompt = mock_triage.call_args.args[0]
        assert "[High] A follow-up turn gets the output question" in prompt
        assert own_prs.AUTOMATED_REVIEW_TRIAGE_RULE in prompt
        assert mock_comments.mark_comment_deferred.call_args.args[3] == "22"

    def test_each_comment_kind_keeps_its_own_baseline_flag(self, tmp_path):
        platform = MagicMock()
        body = make_comment(id=30, author_id="reviewer1", comment_kind="review_body",
                            created_at=(datetime.now(timezone.utc) - timedelta(days=3)).isoformat(),
                            resolvable=False)
        issue = make_comment(id=31, author_id="github-actions", comment_kind="issue_comment",
                             created_at=(datetime.now(timezone.utc) - timedelta(days=3)).isoformat(),
                             resolvable=False)
        platform.get_pr_comments.return_value = [body, issue]
        config = {"_state_dir": tmp_path, "bitbucket": {"user_account_id": "me"}, "workspace": {"repos": []}}
        seen = {"review_bodies_baselined": True}

        with patch("features.own_prs.comments") as mock_comments, \
             patch("features.own_prs.run_balanced", return_value='{"results": [{"id": 0, "actionable": true, "reason": "clear"}]}'), \
             patch("features.own_prs.q.enqueue_job"), \
             patch("features.own_prs.log"):
            mock_comments.has_comment_state.return_value = True
            mock_comments.fetch_and_detect_comments.return_value = {"new": [body, issue], "edited": []}
            mock_comments.get_unprocessed_comments.return_value = []
            mock_comments.get_deferred_comments.return_value = []
            own_prs._check_comments(config, "test", platform, make_pr(), "http://base", seen=seen)

        seen_ids = [c.args[3] for c in mock_comments.mark_comment_seen.call_args_list]
        assert seen_ids == ["31"]
        assert seen["issue_comments_baselined"] is True

    def test_new_comment_pushes_existing_window(self, tmp_path):
        platform = MagicMock()
        comment = make_comment(id=11, author_id="reviewer1", body="Also fix this")
        platform.get_pr_comments.return_value = [comment]
        pr = make_pr()
        config = {"_state_dir": tmp_path, "bitbucket": {"user_account_id": "me"}, "workspace": {"repos": []}}
        old_deadline = (datetime.now(timezone.utc) + timedelta(minutes=5)).isoformat()
        seen = {"fix_deadline": old_deadline}

        with patch("features.own_prs.comments") as mock_comments, \
             patch("features.own_prs.run_balanced", return_value='{"results": [{"id": 0, "actionable": true, "reason": "clear"}]}'), \
             patch("features.own_prs.q.enqueue_job") as mock_enqueue, \
             patch("features.own_prs.log"):
            mock_comments.fetch_and_detect_comments.return_value = {"new": [comment], "edited": []}
            mock_comments.get_unprocessed_comments.return_value = []
            mock_comments.get_deferred_comments.return_value = [
                {"comment_id": "10", "state": "deferred", "error_count": 0, "last_checked_at": None},
                {"comment_id": "11", "state": "deferred", "error_count": 0, "last_checked_at": None},
            ]
            own_prs._check_comments(config, "test", platform, pr, "http://base", seen=seen)
        assert datetime.fromisoformat(seen["fix_deadline"]) > datetime.fromisoformat(old_deadline)
        mock_enqueue.assert_not_called()

    def test_expired_window_flushes_single_batch_job(self, tmp_path):
        platform = MagicMock()
        c1 = make_comment(id=10, author_id="reviewer1", body="Fix this")
        c2 = make_comment(id=11, author_id="reviewer1", body="Fix that")
        platform.get_pr_comments.return_value = [c1, c2]
        pr = make_pr()
        config = {"_state_dir": tmp_path, "bitbucket": {"user_account_id": "me"}, "workspace": {"repos": []}}
        seen = {"fix_deadline": (datetime.now(timezone.utc) - timedelta(seconds=1)).isoformat(),
                "ledger_imported": True}

        with patch("features.own_prs.comments") as mock_comments, \
             patch("features.own_prs.q.enqueue_job") as mock_enqueue, \
             patch("features.own_prs.log"):
            mock_comments.fetch_and_detect_comments.return_value = {"new": [], "edited": []}
            mock_comments.get_unprocessed_comments.return_value = []
            mock_comments.get_deferred_comments.return_value = [
                {"comment_id": "10", "state": "deferred", "error_count": 0, "last_checked_at": None},
                {"comment_id": "11", "state": "deferred", "error_count": 0, "last_checked_at": None},
            ]
            own_prs._check_comments(config, "test", platform, pr, "http://base", seen=seen)
        mock_enqueue.assert_called_once()
        assert mock_enqueue.call_args[0][1] == "fix_pr_comments"
        assert mock_enqueue.call_args[1]["payload"]["comment_ids"] == ["10", "11"]
        assert "fix_deadline" not in seen

    def test_unexpired_window_does_not_flush(self, tmp_path):
        platform = MagicMock()
        c1 = make_comment(id=10, author_id="reviewer1", body="Fix this")
        platform.get_pr_comments.return_value = [c1]
        pr = make_pr()
        config = {"_state_dir": tmp_path, "bitbucket": {"user_account_id": "me"}, "workspace": {"repos": []}}
        seen = {"fix_deadline": (datetime.now(timezone.utc) + timedelta(minutes=10)).isoformat()}

        with patch("features.own_prs.comments") as mock_comments, \
             patch("features.own_prs.q.enqueue_job") as mock_enqueue, \
             patch("features.own_prs.log"):
            mock_comments.fetch_and_detect_comments.return_value = {"new": [], "edited": []}
            mock_comments.get_unprocessed_comments.return_value = []
            mock_comments.get_deferred_comments.return_value = [
                {"comment_id": "10", "state": "deferred", "error_count": 0, "last_checked_at": None},
            ]
            own_prs._check_comments(config, "test", platform, pr, "http://base", seen=seen)
        mock_enqueue.assert_not_called()
        assert seen["fix_deadline"]

    def test_flush_carries_ticket_key(self, tmp_path):
        platform = MagicMock()
        c1 = make_comment(id=10, author_id="reviewer1", body="Fix this")
        platform.get_pr_comments.return_value = [c1]
        pr = make_pr()
        config = {"_state_dir": tmp_path, "bitbucket": {"user_account_id": "me"}, "workspace": {"repos": []}}
        seen = {"fix_deadline": (datetime.now(timezone.utc) - timedelta(seconds=1)).isoformat(),
                "ledger_imported": True}

        with patch("features.own_prs.comments") as mock_comments, \
             patch("features.own_prs.q.enqueue_job") as mock_enqueue, \
             patch("features.own_prs.log"):
            mock_comments.fetch_and_detect_comments.return_value = {"new": [], "edited": []}
            mock_comments.get_unprocessed_comments.return_value = []
            mock_comments.get_deferred_comments.return_value = [
                {"comment_id": "10", "state": "deferred", "error_count": 0, "last_checked_at": None},
            ]
            own_prs._check_comments(config, "test", platform, pr, "http://base", seen=seen, ticket_key="DEV-512")
        assert mock_enqueue.call_args[1]["ticket_key"] == "DEV-512"

    def test_first_sight_baselines_old_keeps_recent(self, tmp_path):
        platform = MagicMock()
        old = make_comment(id=1, author_id="reviewer1", body="old", created_at="2020-01-01T00:00:00+00:00")
        recent_ts = (datetime.now(timezone.utc) - timedelta(hours=1)).isoformat()
        recent = make_comment(id=2, author_id="reviewer1", body="recent", created_at=recent_ts)
        platform.get_pr_comments.return_value = [old, recent]
        pr = make_pr()
        config = {"_state_dir": tmp_path, "bitbucket": {"user_account_id": "me"}, "workspace": {"repos": []}}

        with patch("features.own_prs.comments") as mock_comments, \
             patch("features.own_prs.run_balanced", return_value='{"results": [{"id": 0, "actionable": false, "reason": "q"}]}'), \
             patch("features.own_prs.q.enqueue_job"), \
             patch("features.own_prs.log"):
            mock_comments.has_comment_state.return_value = False
            mock_comments.fetch_and_detect_comments.return_value = {"new": [old, recent], "edited": []}
            mock_comments.get_unprocessed_comments.return_value = []
            mock_comments.get_deferred_comments.return_value = []
            own_prs._check_comments(config, "test", platform, pr, "http://base")

        seen_ids = [c[0][3] for c in mock_comments.mark_comment_seen.call_args_list]
        processing_ids = [c[0][3] for c in mock_comments.mark_comment_processing.call_args_list]
        assert seen_ids == ["1"]
        assert "2" in processing_ids
        assert "1" not in processing_ids

    def test_classifier_failure_retries_not_finalize(self, tmp_path):
        platform = MagicMock()
        comment = make_comment(id=10, author_id="reviewer1", body="Restore the pluralize please")
        platform.get_pr_comments.return_value = [comment]
        pr = make_pr()
        config = {"_state_dir": tmp_path, "bitbucket": {"user_account_id": "me"}, "workspace": {"repos": []}}

        with patch("features.own_prs.comments") as mock_comments, \
             patch("features.own_prs.run_balanced", return_value=""), \
             patch("features.own_prs.log"):
            mock_comments.fetch_and_detect_comments.return_value = {"new": [comment], "edited": []}
            mock_comments.get_unprocessed_comments.return_value = []
            mock_comments.get_deferred_comments.return_value = []
            own_prs._check_comments(config, "test", platform, pr, "http://base")
        # The classifier not answering says nothing about the comment, so it
        # must not spend the retry budget that decides when frshty gives up.
        mock_comments.mark_comment_error.assert_not_called()
        mock_comments.mark_comment_retryable.assert_called_once()
        mock_comments.mark_comment_processed.assert_not_called()
        platform.push_branch.assert_not_called()

    def test_emits_detection_event_with_count(self, tmp_path):
        platform = MagicMock()
        c1 = make_comment(id=10, author_id="r1", body="one")
        c2 = make_comment(id=11, author_id="r2", body="two")
        platform.get_pr_comments.return_value = [c1, c2]
        pr = make_pr()
        config = {"_state_dir": tmp_path, "bitbucket": {"user_account_id": "me"}, "workspace": {"repos": []}}

        with patch("features.own_prs.comments") as mock_comments, \
             patch("features.own_prs.run_balanced", return_value='{"results": [{"id": 0, "actionable": false, "reason": "q"}, {"id": 1, "actionable": false, "reason": "q"}]}'), \
             patch("features.own_prs.log.emit") as mock_emit:
            mock_comments.fetch_and_detect_comments.return_value = {"new": [c1, c2], "edited": []}
            mock_comments.get_unprocessed_comments.return_value = []
            mock_comments.get_deferred_comments.return_value = []
            own_prs._check_comments(config, "test", platform, pr, "http://base")

        detected = [c for c in mock_emit.call_args_list if c[0][0] == "pr_comments_detected"]
        assert len(detected) == 1
        assert detected[0][1]["meta"]["count"] == 2
        assert len(detected[0][1]["meta"]["comments"]) == 2

    def test_reclaims_orphaned_processing_comment(self, tmp_path):
        platform = MagicMock()
        comment = make_comment(id=10, author_id="reviewer1", body="Fix this")
        platform.get_pr_comments.return_value = [comment]
        pr = make_pr()
        config = {"_state_dir": tmp_path, "bitbucket": {"user_account_id": "me"}, "workspace": {"repos": []}}
        stale = (datetime.now(timezone.utc) - timedelta(seconds=own_prs.RECLAIM_STALE_SECONDS + 60)).isoformat()

        with patch("features.own_prs.comments") as mock_comments, \
             patch("features.own_prs.q.enqueue_job") as mock_enqueue, \
             patch("features.own_prs.log"):
            mock_comments.fetch_and_detect_comments.return_value = {"new": [], "edited": []}
            mock_comments.get_unprocessed_comments.return_value = [
                {"comment_id": "10", "state": "processing", "error_count": 0, "last_checked_at": stale},
            ]
            mock_comments.get_deferred_comments.return_value = [
                {"comment_id": "10", "state": "deferred", "error_count": 0, "last_checked_at": None},
            ]
            own_prs._check_comments(config, "test", platform, pr, "http://base")
        mock_comments.mark_comment_deferred.assert_called_once()
        mock_enqueue.assert_called_once()
        assert mock_enqueue.call_args[0][1] == "fix_pr_comments"
        assert mock_enqueue.call_args[1]["payload"]["comment_ids"] == ["10"]

    def test_skips_fresh_processing_comment(self, tmp_path):
        platform = MagicMock()
        comment = make_comment(id=10, author_id="reviewer1", body="Fix this")
        platform.get_pr_comments.return_value = [comment]
        pr = make_pr()
        config = {"_state_dir": tmp_path, "bitbucket": {"user_account_id": "me"}, "workspace": {"repos": []}}
        fresh = datetime.now(timezone.utc).isoformat()

        with patch("features.own_prs.comments") as mock_comments, \
             patch("features.own_prs.q.enqueue_job") as mock_enqueue, \
             patch("features.own_prs.log"):
            mock_comments.fetch_and_detect_comments.return_value = {"new": [], "edited": []}
            mock_comments.get_unprocessed_comments.return_value = [
                {"comment_id": "10", "state": "processing", "error_count": 0, "last_checked_at": fresh},
            ]
            mock_comments.get_deferred_comments.return_value = []
            own_prs._check_comments(config, "test", platform, pr, "http://base")
        mock_enqueue.assert_not_called()

    def test_stops_retrying_past_cap(self, tmp_path):
        platform = MagicMock()
        comment = make_comment(id=10, author_id="reviewer1", body="Fix this")
        platform.get_pr_comments.return_value = [comment]
        pr = make_pr()
        config = {"_state_dir": tmp_path, "bitbucket": {"user_account_id": "me"}, "workspace": {"repos": []}}

        with patch("features.own_prs.comments") as mock_comments, \
             patch("features.own_prs.q.enqueue_job") as mock_enqueue, \
             patch("features.own_prs.log"):
            mock_comments.fetch_and_detect_comments.return_value = {"new": [], "edited": []}
            mock_comments.get_unprocessed_comments.return_value = [
                {"comment_id": "10", "state": "new", "error_count": own_prs.MAX_COMMENT_RETRIES + 1, "last_checked_at": None},
            ]
            mock_comments.get_deferred_comments.return_value = []
            own_prs._check_comments(config, "test", platform, pr, "http://base")
        mock_enqueue.assert_not_called()

    def test_abandoned_comment_is_announced_once(self, tmp_path):
        """A comment past the cap is dropped with a bare continue.

        Nothing reaches the event feed, so a comment that frshty gave up on
        looks the same as a comment nobody ever left. Announce it once, then
        stay quiet."""
        platform = MagicMock()
        comment = make_comment(id=10, author_id="reviewer1", body="Fix this")
        platform.get_pr_comments.return_value = [comment]
        pr = make_pr()
        config = {"_state_dir": tmp_path, "bitbucket": {"user_account_id": "me"}, "workspace": {"repos": []}}
        seen = {}

        def _run():
            with patch("features.own_prs.comments") as mock_comments, \
                 patch("features.own_prs.q.enqueue_job"), \
                 patch("features.own_prs.log.emit") as mock_emit:
                mock_comments.fetch_and_detect_comments.return_value = {"new": [], "edited": []}
                mock_comments.get_unprocessed_comments.return_value = [
                    {"comment_id": "10", "state": "new",
                     "error_count": own_prs.MAX_COMMENT_RETRIES + 1, "last_checked_at": None},
                ]
                mock_comments.get_deferred_comments.return_value = []
                own_prs._check_comments(config, "test", platform, pr, "http://base", seen=seen)
            return [c.args[0] for c in mock_emit.call_args_list]

        assert "pr_comment_abandoned" in _run()
        assert "pr_comment_abandoned" not in _run()

    def test_resolved_comment_not_processed(self, tmp_path):
        platform = MagicMock()
        comment = make_comment(id=10, author_id="reviewer1", body="Fix this", resolved=True)
        platform.get_pr_comments.return_value = [comment]
        pr = make_pr()
        config = {"_state_dir": tmp_path, "bitbucket": {"user_account_id": "me"}, "workspace": {"repos": []}}

        with patch("features.own_prs.comments") as mock_comments, \
             patch("features.own_prs.run_balanced") as mock_sonnet, \
             patch("features.own_prs.q.enqueue_job") as mock_enqueue, \
             patch("features.own_prs.log"):
            mock_comments.unowed_comment_ids.return_value = set()
            mock_comments.fetch_and_detect_comments.return_value = {"new": [comment], "edited": []}
            mock_comments.get_unprocessed_comments.return_value = []
            mock_comments.get_deferred_comments.return_value = []
            own_prs._check_comments(config, "test", platform, pr, "http://base")
        mock_sonnet.assert_not_called()
        mock_enqueue.assert_not_called()
        mock_comments.mark_comment_processing.assert_not_called()

    def test_reclaim_marks_resolved_processed(self, tmp_path):
        platform = MagicMock()
        comment = make_comment(id=10, author_id="reviewer1", body="Fix this", resolved=True)
        platform.get_pr_comments.return_value = [comment]
        pr = make_pr()
        config = {"_state_dir": tmp_path, "bitbucket": {"user_account_id": "me"}, "workspace": {"repos": []}}
        stale = (datetime.now(timezone.utc) - timedelta(seconds=own_prs.RECLAIM_STALE_SECONDS + 60)).isoformat()

        with patch("features.own_prs.comments") as mock_comments, \
             patch("features.own_prs.q.enqueue_job") as mock_enqueue, \
             patch("features.own_prs.log"):
            mock_comments.unowed_comment_ids.return_value = set()
            mock_comments.fetch_and_detect_comments.return_value = {"new": [], "edited": []}
            mock_comments.get_unprocessed_comments.return_value = [
                {"comment_id": "10", "state": "processing", "error_count": 0, "last_checked_at": stale},
            ]
            mock_comments.get_deferred_comments.return_value = []
            own_prs._check_comments(config, "test", platform, pr, "http://base")
        mock_comments.mark_comment_processed.assert_called_once()
        mock_enqueue.assert_not_called()

    def test_reclaim_marks_deleted_when_gone_upstream(self, tmp_path):
        platform = MagicMock()
        platform.get_pr_comments.return_value = [make_comment(id=10, author_id="reviewer1")]
        pr = make_pr()
        config = {"_state_dir": tmp_path, "bitbucket": {"user_account_id": "me"}, "workspace": {"repos": []}}

        with patch("features.own_prs.comments") as mock_comments, \
             patch("features.own_prs.q.enqueue_job") as mock_enqueue, \
             patch("features.own_prs.log"):
            mock_comments.fetch_and_detect_comments.return_value = {"new": [], "edited": []}
            mock_comments.get_unprocessed_comments.return_value = [
                {"comment_id": "99", "state": "new", "error_count": 1, "last_checked_at": None},
            ]
            mock_comments.get_deferred_comments.return_value = []
            own_prs._check_comments(config, "test", platform, pr, "http://base")
        mock_comments.mark_comment_deleted.assert_called_once()
        assert mock_comments.mark_comment_deleted.call_args[0][3] == "99"
        mock_enqueue.assert_not_called()

    def test_failed_read_touches_nothing(self, tmp_path):
        """A failed read used to look exactly like a PR with no comments.
        Reconciling against it marks every open comment deleted, and a deleted
        comment is never retried again."""
        platform = MagicMock()
        platform.get_pr_comments.return_value = None
        pr = make_pr()
        config = {"_state_dir": tmp_path, "bitbucket": {"user_account_id": "me"}, "workspace": {"repos": []}}

        with patch("features.own_prs.comments") as mock_comments, \
             patch("features.own_prs.q.enqueue_job") as mock_enqueue, \
             patch("features.own_prs.log.emit") as mock_emit:
            mock_comments.fetch_and_detect_comments.return_value = {"new": [], "edited": []}
            mock_comments.get_unprocessed_comments.return_value = [
                {"comment_id": "99", "state": "new", "error_count": 1, "last_checked_at": None},
            ]
            mock_comments.get_deferred_comments.return_value = []
            own_prs._check_comments(config, "test", platform, pr, "http://base")
        mock_comments.mark_comment_deleted.assert_not_called()
        mock_comments.get_unprocessed_comments.assert_not_called()
        mock_comments.get_deferred_comments.assert_not_called()
        mock_enqueue.assert_not_called()
        assert any(c.args[0] == "pr_comments_read_failed" for c in mock_emit.call_args_list)

    def test_a_false_tombstone_in_a_resolved_thread_gets_registered(self, tmp_path):
        """A wrongly deleted follow-up counted as settled leaves its thread
        resolved, and a resolved comment never reaches registration."""
        root = make_comment(id=10, author_id="r1", resolved=True, thread_id="T1")
        reply = make_comment(id=11, author_id="r1", body="still wrong", resolved=True, thread_id="T1")
        platform = MagicMock()
        platform.get_pr_comments.return_value = [root, reply]
        pr = make_pr()
        config = {"_state_dir": tmp_path, "bitbucket": {"user_account_id": "me"}, "workspace": {"repos": []}}

        with patch("features.own_prs.comments") as mock_comments, \
             patch("features.own_prs.run_balanced",
                   return_value='{"results": [{"id": 0, "actionable": true, "reason": "clear"}]}'), \
             patch("features.own_prs.q.enqueue_job"), \
             patch("features.own_prs.log"):
            mock_comments.unowed_comment_ids.return_value = {"10"}
            mock_comments.fetch_and_detect_comments.return_value = {"new": [], "edited": [reply]}
            mock_comments.get_unprocessed_comments.return_value = []
            mock_comments.get_deferred_comments.return_value = []
            own_prs._check_comments(config, "test", platform, pr, "http://base", seen={})

        assert mock_comments.unowed_comment_ids.call_args[0][3] == {"10", "11"}
        mock_comments.mark_comment_processing.assert_called_once()
        assert mock_comments.mark_comment_processing.call_args[0][3] == "11"

    def test_a_genuinely_emptied_pr_still_reconciles(self, tmp_path):
        """An honest empty read must still settle the rows it leaves behind,
        or a reviewer who deletes every comment freezes them for good."""
        platform = MagicMock()
        platform.get_pr_comments.return_value = []
        pr = make_pr()
        config = {"_state_dir": tmp_path, "bitbucket": {"user_account_id": "me"}, "workspace": {"repos": []}}

        with patch("features.own_prs.comments") as mock_comments, \
             patch("features.own_prs.q.enqueue_job"), \
             patch("features.own_prs.log"):
            mock_comments.has_comment_state.return_value = True
            mock_comments.fetch_and_detect_comments.return_value = {"new": [], "edited": []}
            mock_comments.get_unprocessed_comments.return_value = [
                {"comment_id": "99", "state": "new", "error_count": 1, "last_checked_at": None},
            ]
            mock_comments.get_deferred_comments.return_value = []
            own_prs._check_comments(config, "test", platform, pr, "http://base")
        mock_comments.mark_comment_deleted.assert_called_once()
        assert mock_comments.mark_comment_deleted.call_args[0][3] == "99"

class TestFalseTombstoneRecovery:
    """End-to-end against a real database: no row the platform still reports
    may stay marked deleted, because 'deleted' silences the comment and pins
    its thread shut against every later reply."""

    def _config(self, tmp_path):
        return {"_state_dir": tmp_path, "bitbucket": {"user_account_id": "me"},
                "workspace": {"repos": []}}

    def _run(self, tmp_path, platform_comments):
        platform = MagicMock()
        platform.get_pr_comments.return_value = platform_comments
        with patch("features.own_prs.run_balanced",
                   return_value='{"results": [{"id": 0, "actionable": true, "reason": "clear"}]}'), \
             patch("features.own_prs.q.enqueue_job"), \
             patch("features.own_prs.log"):
            own_prs._check_comments(self._config(tmp_path), "test", platform,
                                    make_pr(repo="r", id=1), "http://base", seen={})

    def _state(self, comment_id):
        row = db.query_one(
            "SELECT state FROM comment_state WHERE resource_id='r/1' AND comment_id=?",
            (comment_id,))
        return row["state"] if row else None

    def test_a_tombstone_in_a_resolved_thread_settles_and_lets_the_next_reply_in(
            self, fresh_db, tmp_path):
        state.init("test")
        root = make_comment(id=10, author_id="reviewer1", resolved=True, thread_id="T1",
                            created_at="2026-01-01T00:00:00Z", updated_at="2026-01-01T00:00:00Z")
        comments.mark_comment_processing("test", "pr", "r/1", "10", "2026-01-01T00:00:00Z")
        comments.mark_comment_deleted("test", "pr", "r/1", "10")

        self._run(tmp_path, [root])
        assert self._state("10") == "processed"

        reply = make_comment(id=11, author_id="reviewer1", body="still wrong", resolved=True,
                             thread_id="T1", parent_id=10,
                             created_at="2026-02-01T00:00:00Z", updated_at="2026-02-01T00:00:00Z")
        self._run(tmp_path, [root, reply])
        assert self._state("11") == "deferred"

    def test_a_tombstone_in_a_live_thread_is_registered_not_settled(self, fresh_db, tmp_path):
        state.init("test")
        live = make_comment(id=10, author_id="reviewer1", body="fix this", thread_id="T1",
                            created_at="2026-01-01T00:00:00Z", updated_at="2026-01-01T00:00:00Z")
        comments.mark_comment_processing("test", "pr", "r/1", "10", "2026-01-01T00:00:00Z")
        comments.mark_comment_deleted("test", "pr", "r/1", "10")

        self._run(tmp_path, [live])
        assert self._state("10") == "deferred"

    def test_a_comment_the_platform_dropped_keeps_its_tombstone(self, fresh_db, tmp_path):
        state.init("test")
        other = make_comment(id=20, author_id="reviewer1", thread_id="T2",
                             created_at="2026-01-01T00:00:00Z", updated_at="2026-01-01T00:00:00Z")
        comments.mark_comment_seen("test", "pr", "r/1", "20", "2026-01-01T00:00:00Z")
        comments.mark_comment_processing("test", "pr", "r/1", "10", "2026-01-01T00:00:00Z")
        comments.mark_comment_deleted("test", "pr", "r/1", "10")

        self._run(tmp_path, [other])
        assert self._state("10") == "deleted"


class TestReopenAnsweredThreads:
    def test_reply_after_resolve_clears_the_flag_on_the_whole_thread(self):
        root = make_comment(id=10, author_id="r1", resolved=True, thread_id="T1")
        reply = make_comment(id=11, author_id="r1", resolved=True, thread_id="T1")
        reopened = own_prs._reopen_answered_threads([root, reply], {"10"})
        assert reopened == ["T1"]
        assert root["resolved"] is False
        assert reply["resolved"] is False

    def test_thread_with_nothing_settled_in_it_keeps_the_flag(self):
        root = make_comment(id=10, author_id="r1", resolved=True, thread_id="T1")
        reply = make_comment(id=11, author_id="r1", resolved=True, thread_id="T1")
        reopened = own_prs._reopen_answered_threads([root, reply], set())
        assert reopened == []
        assert root["resolved"] is True
        assert reply["resolved"] is True

    def test_fully_settled_thread_keeps_the_flag(self):
        root = make_comment(id=10, author_id="r1", resolved=True, thread_id="T1")
        reply = make_comment(id=11, author_id="r1", resolved=True, thread_id="T1")
        assert own_prs._reopen_answered_threads([root, reply], {"10", "11"}) == []
        assert root["resolved"] is True

    def test_unresolved_thread_is_untouched(self):
        root = make_comment(id=10, author_id="r1", resolved=False, thread_id="T1")
        reply = make_comment(id=11, author_id="r1", resolved=False, thread_id="T1")
        assert own_prs._reopen_answered_threads([root, reply], {"10"}) == []

    def test_one_reopened_thread_does_not_reopen_its_neighbour(self):
        a_root = make_comment(id=10, author_id="r1", resolved=True, thread_id="T1")
        a_reply = make_comment(id=11, author_id="r1", resolved=True, thread_id="T1")
        b_root = make_comment(id=20, author_id="r1", resolved=True, thread_id="T2")
        own_prs._reopen_answered_threads([a_root, a_reply, b_root], {"10"})
        assert a_reply["resolved"] is False
        assert b_root["resolved"] is True

    def test_threads_are_grouped_by_parent_when_the_adapter_has_no_thread_id(self):
        root = make_comment(id=10, author_id="r1", resolved=True)
        reply = make_comment(id=11, author_id="r1", resolved=True, parent_id=10)
        other = make_comment(id=20, author_id="r1", resolved=True)
        reopened = own_prs._reopen_answered_threads([root, reply, other], {"10"})
        assert reopened == ["10"]
        assert root["resolved"] is False
        assert reply["resolved"] is False
        assert other["resolved"] is True

    def test_a_parent_cycle_does_not_hang(self):
        a = make_comment(id=10, author_id="r1", resolved=True, parent_id=11)
        b = make_comment(id=11, author_id="r1", resolved=True, parent_id=10)
        own_prs._reopen_answered_threads([a, b], {"10"})

    def test_our_own_reply_does_not_reopen_the_thread(self):
        """Our reply never enters comment_state, so counting it as owed would
        reopen its thread on every poll for the life of the PR."""
        root = make_comment(id=10, author_id="r1", resolved=True, thread_id="T1")
        ours = make_comment(id=11, author_id="me", resolved=True, thread_id="T1")
        assert own_prs._reopen_answered_threads([root, ours], {"10"}, "me") == []
        assert root["resolved"] is True

    def test_a_reviewer_reply_still_reopens_a_thread_we_replied_on(self):
        root = make_comment(id=10, author_id="r1", resolved=True, thread_id="T1")
        ours = make_comment(id=11, author_id="me", resolved=True, thread_id="T1")
        theirs = make_comment(id=12, author_id="r1", resolved=True, thread_id="T1")
        assert own_prs._reopen_answered_threads([root, ours, theirs], {"10"}, "me") == ["T1"]
        assert theirs["resolved"] is False


class TestSelfId:
    def test_github_instance_reads_the_login(self):
        config = {"job": {"platform": "github"}, "github": {"user": "me-gh"},
                  "bitbucket": {"user_account_id": "me-bb"}}
        assert own_prs._self_id(config) == "me-gh"

    def test_bitbucket_instance_reads_the_account_id(self):
        config = {"job": {"platform": "bitbucket"}, "bitbucket": {"user_account_id": "me-bb"}}
        assert own_prs._self_id(config) == "me-bb"

    def test_missing_platform_falls_back_to_the_account_id(self):
        assert own_prs._self_id({"bitbucket": {"user_account_id": "me-bb"}}) == "me-bb"

    def test_github_instance_without_a_configured_login_asks_the_adapter(self):
        platform = MagicMock()
        platform.self_id.return_value = "dakotajastroco"
        config = {"job": {"platform": "github"}, "github": {"repo": ["org/svc"]}}
        assert own_prs._self_id(config, platform) == "dakotajastroco"

    def test_github_instance_without_a_login_or_an_adapter_is_empty(self):
        config = {"job": {"platform": "github"}, "github": {"repo": ["org/svc"]}}
        assert own_prs._self_id(config) == ""


class TestReopenedThreadEndToEnd:
    def _config(self, tmp_path):
        return {"_state_dir": tmp_path, "job": {"platform": "github", "key": "test"},
                "github": {"user": "me-gh"}, "workspace": {"repos": []}}

    def test_reply_after_resolve_is_deferred_for_a_fix(self, tmp_path):
        platform = MagicMock()
        root = make_comment(id=10, author_id="mukouven", body="Add a fingerprint",
                            resolved=True, thread_id="T1")
        reply = make_comment(id=11, author_id="mukouven", resolved=True, thread_id="T1",
                             body="Reopening - this landed as resolved but the line is unchanged")
        platform.get_pr_comments.return_value = [root, reply]
        pr = make_pr()
        seen = {}

        with patch("features.own_prs.comments") as mock_comments, \
             patch("features.own_prs.run_balanced",
                   return_value='{"results": [{"id": 0, "actionable": true, "reason": "clear"}]}'), \
             patch("features.own_prs.q.enqueue_job"), \
             patch("features.own_prs.log"):
            mock_comments.unowed_comment_ids.return_value = {"10"}
            mock_comments.fetch_and_detect_comments.return_value = {"new": [reply], "edited": []}
            mock_comments.get_unprocessed_comments.return_value = []
            mock_comments.get_deferred_comments.return_value = []
            own_prs._check_comments(self._config(tmp_path), "test", platform, pr,
                                    "http://base", seen=seen)

        mock_comments.mark_comment_deferred.assert_called_once()
        assert mock_comments.mark_comment_deferred.call_args[0][3] == "11"

    def test_reopened_thread_emits_an_event(self, tmp_path):
        platform = MagicMock()
        root = make_comment(id=10, author_id="mukouven", resolved=True, thread_id="T1")
        reply = make_comment(id=11, author_id="mukouven", resolved=True, thread_id="T1")
        platform.get_pr_comments.return_value = [root, reply]

        with patch("features.own_prs.comments") as mock_comments, \
             patch("features.own_prs.run_balanced",
                   return_value='{"results": [{"id": 0, "actionable": true, "reason": "clear"}]}'), \
             patch("features.own_prs.q.enqueue_job"), \
             patch("features.own_prs.log.emit") as mock_emit:
            mock_comments.unowed_comment_ids.return_value = {"10"}
            mock_comments.fetch_and_detect_comments.return_value = {"new": [reply], "edited": []}
            mock_comments.get_unprocessed_comments.return_value = []
            mock_comments.get_deferred_comments.return_value = []
            own_prs._check_comments(self._config(tmp_path), "test", platform, make_pr(),
                                    "http://base", seen={})

        events = [c[0][0] for c in mock_emit.call_args_list]
        assert "pr_thread_reopened" in events

    def test_a_reply_frshty_wrote_itself_is_not_a_reopen(self, tmp_path):
        platform = MagicMock()
        root = make_comment(id=10, author_id="mukouven", resolved=True, thread_id="T1")
        reply = make_comment(id=11, author_id="me-gh", body="fixed in abc123",
                             resolved=True, thread_id="T1")
        platform.get_pr_comments.return_value = [root, reply]

        with patch("features.own_prs.comments") as mock_comments, \
             patch("features.own_prs.run_balanced") as mock_classify, \
             patch("features.own_prs.q.enqueue_job") as mock_enqueue, \
             patch("features.own_prs.log"):
            mock_comments.unowed_comment_ids.return_value = {"10"}
            mock_comments.fetch_and_detect_comments.return_value = {"new": [reply], "edited": []}
            mock_comments.get_unprocessed_comments.return_value = []
            mock_comments.get_deferred_comments.return_value = []
            own_prs._check_comments(self._config(tmp_path), "test", platform, make_pr(),
                                    "http://base", seen={})

        mock_classify.assert_not_called()
        mock_enqueue.assert_not_called()
        mock_comments.mark_comment_deferred.assert_not_called()

    def test_reclaim_does_not_close_a_reopened_thread(self, tmp_path):
        platform = MagicMock()
        root = make_comment(id=10, author_id="mukouven", resolved=True, thread_id="T1")
        reply = make_comment(id=11, author_id="mukouven", resolved=True, thread_id="T1")
        platform.get_pr_comments.return_value = [root, reply]

        with patch("features.own_prs.comments") as mock_comments, \
             patch("features.own_prs.q.enqueue_job"), \
             patch("features.own_prs.log"):
            mock_comments.unowed_comment_ids.return_value = {"10"}
            mock_comments.fetch_and_detect_comments.return_value = {"new": [], "edited": []}
            mock_comments.get_unprocessed_comments.return_value = [
                {"comment_id": "11", "state": "new", "error_count": 1, "last_checked_at": None},
            ]
            mock_comments.get_deferred_comments.return_value = []
            own_prs._check_comments(self._config(tmp_path), "test", platform, make_pr(),
                                    "http://base", seen={})

        mock_comments.mark_comment_processed.assert_not_called()
        mock_comments.mark_comment_deferred.assert_called_once()
        assert mock_comments.mark_comment_deferred.call_args[0][3] == "11"


class TestFixComment:
    @pytest.fixture(autouse=True)
    def _worktree_is_a_repo(self, tmp_path):
        """_ensure_worktree is stubbed with tmp_path, and the fix path reads
        the worktree with git before it runs the agent so it can tell the
        agent's output from dirt it inherited. Make tmp_path a real repo so
        that read succeeds and these tests keep measuring what follows it."""
        subprocess.run(["git", "init", "-q"], cwd=str(tmp_path), check=True)

    def _payload(self, **comment_kw):
        return {
            "pr": make_pr(),
            "comment": make_comment(id=10, author_id="reviewer1", body="Fix this function", **comment_kw),
        }

    def test_emits_code_written_before_addressed(self, tmp_path):
        platform = MagicMock()
        platform.push_branch.return_value = {"ok": True}
        config = {"_state_dir": tmp_path, "_base_url": "http://base", "job": {"key": "test"}}

        with patch("features.own_prs.make_platform", return_value=platform), \
             patch("features.own_prs._ensure_worktree", return_value=tmp_path), \
             patch("features.own_prs.run_claude_code", return_value="done"), \
             patch("features.own_prs._commit_fix", return_value=(True, "")), \
             patch("features.own_prs.comments.mark_comment_processed"), \
             patch("features.own_prs.log.emit") as mock_emit:
            ok, _ = own_prs.fix_comment(config, self._payload())

        assert ok is True
        platform.push_branch.assert_called_once()
        platform.resolve_comment.assert_called_once()
        events = [c[0][0] for c in mock_emit.call_args_list]
        assert events.index("pr_comment_code_written") < events.index("pr_comment_addressed")

    def test_review_comment_reaches_the_commit_subject(self, tmp_path):
        platform = MagicMock()
        platform.push_branch.return_value = {"ok": True}
        config = {"_state_dir": tmp_path, "_base_url": "http://base", "job": {"key": "test"}}

        with patch("features.own_prs.make_platform", return_value=platform), \
             patch("features.own_prs._ensure_worktree", return_value=tmp_path), \
             patch("features.own_prs.run_claude_code", return_value="done") as fixer, \
             patch("features.own_prs._commit_fix", return_value=(True, "")) as mock_commit, \
             patch("features.own_prs.comments.mark_comment_processed"), \
             patch("features.own_prs.log.emit"):
            own_prs.fix_comment(config, self._payload())

        assert mock_commit.call_args.kwargs["context"] == "Fix this function"
        assert own_prs.COMMIT_SUBJECT_RULE in fixer.call_args[0][0], (
            "--allowedTools is a grant, not an exclusive list, so this fixer "
            "can be given Bash by a settings file and commit on its own; the "
            "prompt must carry the commit subject rule")

    def test_resolve_failure_marks_error_not_processed(self, tmp_path):
        platform = MagicMock()
        platform.push_branch.return_value = {"ok": True}
        platform.resolve_comment.return_value = {"status": "error", "detail": "boom"}
        config = {"_state_dir": tmp_path, "_base_url": "http://base", "job": {"key": "test"}}

        with patch("features.own_prs.make_platform", return_value=platform), \
             patch("features.own_prs._ensure_worktree", return_value=tmp_path), \
             patch("features.own_prs.run_claude_code", return_value="done"), \
             patch("features.own_prs._commit_fix", return_value=(True, "")), \
             patch("features.own_prs.comments.mark_comment_error") as mock_err, \
             patch("features.own_prs.comments.mark_comment_processed") as mock_proc, \
             patch("features.own_prs.log.emit"):
            ok, reason = own_prs.fix_comment(config, self._payload())

        assert ok is False
        assert reason == "resolve failed"
        mock_err.assert_called_once()
        mock_proc.assert_not_called()

    def test_general_review_body_is_processed_without_thread_resolution(self, tmp_path):
        platform = MagicMock()
        platform.push_branch.return_value = {"ok": True}
        config = {"_state_dir": tmp_path, "_base_url": "http://base", "job": {"key": "test"}}
        payload = self._payload(resolvable=False, comment_kind="review_body")

        with patch("features.own_prs.make_platform", return_value=platform), \
             patch("features.own_prs._ensure_worktree", return_value=tmp_path), \
             patch("features.own_prs.run_claude_code", return_value="done"), \
             patch("features.own_prs._commit_fix", return_value=(True, "")), \
             patch("features.own_prs.comments.mark_comment_processed") as mock_proc, \
             patch("features.own_prs.log.emit"):
            ok, reason = own_prs.fix_comment(config, payload)

        assert ok is True and reason is None
        platform.resolve_comment.assert_not_called()
        mock_proc.assert_called_once()

    def test_no_push_when_claude_fails(self, tmp_path):
        platform = MagicMock()
        config = {"_state_dir": tmp_path, "_base_url": "http://base", "job": {"key": "test"}}

        with patch("features.own_prs.make_platform", return_value=platform), \
             patch("features.own_prs._ensure_worktree", return_value=tmp_path), \
             patch("features.own_prs.run_claude_code", return_value=None), \
             patch("features.own_prs.comments.mark_comment_error") as mock_err, \
             patch("features.own_prs.comments.mark_comment_deferred") as mock_defer, \
             patch("features.own_prs.log.emit"):
            ok, reason = own_prs.fix_comment(config, self._payload())

        assert ok is False
        assert reason == "Claude did not run to completion"
        platform.push_branch.assert_not_called()
        mock_err.assert_not_called()
        mock_defer.assert_called_once()

    def test_worktree_failure_marks_error(self, tmp_path):
        platform = MagicMock()
        config = {"_state_dir": tmp_path, "_base_url": "http://base", "job": {"key": "test"}}

        with patch("features.own_prs.make_platform", return_value=platform), \
             patch("features.own_prs._ensure_worktree", return_value=None), \
             patch("features.own_prs.comments.mark_comment_error") as mock_err, \
             patch("features.own_prs.log.emit"):
            ok, reason = own_prs.fix_comment(config, self._payload())

        assert ok is False
        assert reason == "Could not create worktree"
        mock_err.assert_called_once()

    def test_push_failure_marks_error_not_resolved(self, tmp_path):
        platform = MagicMock()
        platform.push_branch.return_value = {"ok": False, "error": "remote rejected"}
        config = {"_state_dir": tmp_path, "_base_url": "http://base", "job": {"key": "test"}}

        with patch("features.own_prs.make_platform", return_value=platform), \
             patch("features.own_prs._ensure_worktree", return_value=tmp_path), \
             patch("features.own_prs.run_claude_code", return_value="done"), \
             patch("features.own_prs._commit_fix", return_value=(True, "")), \
             patch("features.own_prs.comments.mark_comment_error") as mock_err, \
             patch("features.own_prs.log.emit"):
            ok, reason = own_prs.fix_comment(config, self._payload())

        assert ok is False
        assert reason == "push failed"
        platform.resolve_comment.assert_not_called()
        mock_err.assert_called_once()

    def test_no_changes_hands_the_comment_over_not_resolved(self, tmp_path):
        platform = MagicMock()
        config = {"_state_dir": tmp_path, "_base_url": "http://base", "job": {"key": "test"}}

        with patch("features.own_prs.make_platform", return_value=platform), \
             patch("features.own_prs._ensure_worktree", return_value=tmp_path), \
             patch("features.own_prs.run_claude_code", return_value="done"), \
             patch("features.own_prs._commit_fix", return_value=(False, "no changes produced")), \
             patch("features.own_prs.comments.mark_comment_error") as mock_err, \
             patch("features.own_prs.comments.mark_comment_manual") as mock_manual, \
             patch("features.own_prs.comments.mark_comment_processed") as mock_proc, \
             patch("features.own_prs.log.emit"):
            ok, reason = own_prs.fix_comment(config, self._payload())

        assert ok is False
        assert reason == "no changes produced"
        platform.push_branch.assert_not_called()
        platform.resolve_comment.assert_not_called()
        mock_err.assert_not_called()
        mock_manual.assert_called_once()
        mock_proc.assert_not_called()

    def test_commit_failure_marks_error_not_resolved(self, tmp_path):
        platform = MagicMock()
        config = {"_state_dir": tmp_path, "_base_url": "http://base", "job": {"key": "test"}}

        with patch("features.own_prs.make_platform", return_value=platform), \
             patch("features.own_prs._ensure_worktree", return_value=tmp_path), \
             patch("features.own_prs.run_claude_code", return_value="done"), \
             patch("features.own_prs._commit_fix", return_value=(False, "commit failed: hook rejected")), \
             patch("features.own_prs.comments.mark_comment_error") as mock_err, \
             patch("features.own_prs.log.emit"):
            ok, reason = own_prs.fix_comment(config, self._payload())

        assert ok is False
        assert reason == "commit failed: hook rejected"
        platform.push_branch.assert_not_called()
        platform.resolve_comment.assert_not_called()
        mock_err.assert_called_once()

    def test_exception_marks_error(self, tmp_path):
        platform = MagicMock()
        config = {"_state_dir": tmp_path, "_base_url": "http://base", "job": {"key": "test"}}

        with patch("features.own_prs.make_platform", return_value=platform), \
             patch("features.own_prs._ensure_worktree", side_effect=RuntimeError("boom")), \
             patch("features.own_prs.comments.mark_comment_error") as mock_err, \
             patch("features.own_prs.log.emit"):
            ok, reason = own_prs.fix_comment(config, self._payload())

        assert ok is False
        assert "RuntimeError" in reason
        mock_err.assert_called_once()


class TestFixCommentWorktreeDirt:
    """`_ensure_worktree` resets the tracked files but never runs `git clean`,
    so an untracked file an earlier run left in the PR worktree survives into
    the next one. `add -A` committed it as part of the fix. On a live
    ticket the same shape put a Pipfile on django-api PR 203 twice."""

    def _payload(self):
        return {"pr": make_pr(),
                "comment": make_comment(id=10, author_id="reviewer1", body="Fix this function")}

    def _repo(self, path):
        path.mkdir(parents=True, exist_ok=True)
        subprocess.run(["git", "init", "-q"], cwd=str(path), check=True)
        subprocess.run(["git", "config", "user.email", "t@t"], cwd=str(path), check=True)
        subprocess.run(["git", "config", "user.name", "t"], cwd=str(path), check=True)
        (path / "app.py").write_text("x = 1\n")
        subprocess.run(["git", "add", "-A"], cwd=str(path), check=True)
        subprocess.run(["git", "commit", "-q", "-m", "base"], cwd=str(path), check=True)
        return path

    def _committed(self, wt):
        return subprocess.run(["git", "show", "--name-only", "--format=", "HEAD"],
                              cwd=str(wt), capture_output=True, text=True).stdout.split()

    def _run(self, tmp_path, wt):
        platform = MagicMock()
        platform.push_branch.return_value = {"ok": True}
        platform.resolve_comment.return_value = {"status": "resolved"}
        config = {"_state_dir": tmp_path, "_base_url": "http://base", "job": {"key": "test"}}

        def fake_fix(_prompt, cwd=None, **kwargs):
            (cwd / "app.py").write_text("x = 2\n")
            return "done"

        with patch("features.own_prs.make_platform", return_value=platform), \
             patch("features.own_prs._ensure_worktree", return_value=wt), \
             patch("features.own_prs.run_claude_code", side_effect=fake_fix), \
             patch("features.own_prs.comments"), \
             patch("core.commit_message.run_haiku", return_value="tighten the guard"), \
             patch("features.own_prs.log.emit"):
            return own_prs.fix_comment(config, self._payload())

    def test_inherited_untracked_file_is_not_committed_as_the_fix(self, tmp_path):
        wt = self._repo(tmp_path / "wt")
        (wt / "Pipfile").write_text("[packages]\n")

        ok, reason = self._run(tmp_path, wt)

        assert ok is True, f"the fix must land; got {reason!r}"
        assert self._committed(wt) == ["app.py"], (
            f"only the file the fix run changed belongs in the commit; got {self._committed(wt)}")
        assert (wt / "Pipfile").exists(), (
            "the inherited file stays where it was, it is not deleted behind the operator")

    def test_an_inherited_file_already_in_the_index_is_not_committed(self, tmp_path):
        """An exclude pathspec keeps a path out of the new `add`. A path an
        earlier run already staged is still in the index."""
        wt = self._repo(tmp_path / "wt")
        (wt / "Pipfile").write_text("[packages]\n")
        subprocess.run(["git", "add", "Pipfile"], cwd=str(wt), check=True)

        ok, reason = self._run(tmp_path, wt)

        assert ok is True, f"the fix must land; got {reason!r}"
        assert self._committed(wt) == ["app.py"], (
            f"a pre-staged inherited file must be unstaged, not committed; got {self._committed(wt)}")

    def test_a_file_the_run_writes_under_inherited_dirt_is_committed(self, tmp_path):
        """`git status` collapses an untracked directory into one entry.
        Excluding `newpkg/` would exclude the file the agent then writes into
        it, and the fix would never reach the commit."""
        wt = self._repo(tmp_path / "wt")
        (wt / "newpkg").mkdir()
        (wt / "newpkg" / "left_over.py").write_text("stale = 1\n")
        platform = MagicMock()
        platform.push_branch.return_value = {"ok": True}
        platform.resolve_comment.return_value = {"status": "resolved"}
        config = {"_state_dir": tmp_path, "_base_url": "http://base", "job": {"key": "test"}}

        def fake_fix(_prompt, cwd=None, **kwargs):
            (cwd / "newpkg" / "fix.py").write_text("fixed = 1\n")
            return "done"

        with patch("features.own_prs.make_platform", return_value=platform), \
             patch("features.own_prs._ensure_worktree", return_value=wt), \
             patch("features.own_prs.run_claude_code", side_effect=fake_fix), \
             patch("features.own_prs.comments"), \
             patch("core.commit_message.run_haiku", return_value="add the fix"), \
             patch("features.own_prs.log.emit"):
            ok, reason = own_prs.fix_comment(config, self._payload())

        assert ok is True, f"the fix must land; got {reason!r}"
        assert self._committed(wt) == ["newpkg/fix.py"], (
            "the run's own file belongs in the commit and the inherited one does "
            f"not; got {self._committed(wt)}")

    def test_an_unreadable_worktree_refuses_the_fix(self, tmp_path):
        """Reading a failed `git status` as "nothing was dirty" is what put an
        unrelated file into a fix commit, so the fix is refused instead."""
        not_a_repo = tmp_path / "plain"
        not_a_repo.mkdir()
        platform = MagicMock()
        config = {"_state_dir": tmp_path, "_base_url": "http://base", "job": {"key": "test"}}

        with patch("features.own_prs.make_platform", return_value=platform), \
             patch("features.own_prs._ensure_worktree", return_value=not_a_repo), \
             patch("features.own_prs.run_claude_code") as fixer, \
             patch("features.own_prs.comments") as mock_comments, \
             patch("features.own_prs.log.emit"):
            ok, reason = own_prs.fix_comment(config, self._payload())

        assert ok is False
        assert reason == own_prs.DIRT_UNREADABLE
        assert not fixer.called, "the agent must not run when its output cannot be told apart"
        assert mock_comments.mark_comment_error.called


class TestFixCommentsBatch:
    @pytest.fixture(autouse=True)
    def _worktree_is_a_repo(self, tmp_path):
        """_ensure_worktree is stubbed with tmp_path, and the fix path reads
        the worktree with git before it runs the agent so it can tell the
        agent's output from dirt it inherited. Make tmp_path a real repo so
        that read succeeds and these tests keep measuring what follows it."""
        subprocess.run(["git", "init", "-q"], cwd=str(tmp_path), check=True)

    def _payload(self, ids=("10", "11")):
        return {"pr": make_pr(), "comment_ids": list(ids)}

    def _config(self, tmp_path):
        return {"_state_dir": tmp_path, "_base_url": "http://base", "job": {"key": "test"}}

    def test_single_commit_resolves_all(self, tmp_path):
        platform = MagicMock()
        platform.get_pr_comments.return_value = [
            make_comment(id=10, author_id="r1", body="Fix this"),
            make_comment(id=11, author_id="r1", body="Fix that"),
        ]
        platform.push_branch.return_value = {"ok": True}
        platform.resolve_comment.return_value = {"status": "resolved"}

        with patch("features.own_prs.make_platform", return_value=platform), \
             patch("features.own_prs._ensure_worktree", return_value=tmp_path), \
             patch("features.own_prs.run_claude_code", return_value="done") as mock_claude, \
             patch("features.own_prs._commit_fix", return_value=(True, "")) as mock_commit, \
             patch("features.own_prs.comments") as mock_comments, \
             patch("features.own_prs.log.emit"):
            ok, reason = own_prs.fix_comments_batch(self._config(tmp_path), self._payload())

        assert ok is True
        mock_claude.assert_called_once()
        assert "Fix this" in mock_claude.call_args[0][0]
        assert "Fix that" in mock_claude.call_args[0][0]
        assert own_prs.AUTOMATED_REVIEW_FIX_RULE in mock_claude.call_args[0][0]
        mock_commit.assert_called_once()
        assert "2 review comments" in mock_commit.call_args[0][1]
        assert "Fix this" in mock_commit.call_args.kwargs["context"]
        assert "Fix that" in mock_commit.call_args.kwargs["context"]
        platform.push_branch.assert_called_once()
        assert platform.resolve_comment.call_count == 2
        assert mock_comments.mark_comment_processed.call_count == 2

    def test_failed_read_holds_the_batch_instead_of_deleting_it(self, tmp_path):
        """Marking the batch deleted retires live reviewer comments for good.
        Holding them leaves them in 'processing' for the reclaim pass."""
        platform = MagicMock()
        platform.get_pr_comments.return_value = None

        with patch("features.own_prs.make_platform", return_value=platform), \
             patch("features.own_prs._ensure_worktree", return_value=tmp_path) as mock_wt, \
             patch("features.own_prs.run_claude_code") as mock_claude, \
             patch("features.own_prs.comments") as mock_comments, \
             patch("features.own_prs.log.emit") as mock_emit:
            ok, reason = own_prs.fix_comments_batch(self._config(tmp_path), self._payload())

        assert ok is False
        assert reason == "could not read comments"
        mock_comments.mark_comment_deleted.assert_not_called()
        mock_comments.mark_comment_error.assert_not_called()
        mock_wt.assert_not_called()
        mock_claude.assert_not_called()
        platform.push_branch.assert_not_called()
        assert any(c.args[0] == "pr_comments_read_failed" for c in mock_emit.call_args_list)

    def test_general_review_body_skips_thread_resolution(self, tmp_path):
        platform = MagicMock()
        platform.get_pr_comments.return_value = [
            make_comment(id=10, author_id="r1", body="Add a fingerprint",
                         resolvable=False, comment_kind="review_body"),
        ]
        platform.push_branch.return_value = {"ok": True}

        with patch("features.own_prs.make_platform", return_value=platform), \
             patch("features.own_prs._ensure_worktree", return_value=tmp_path), \
             patch("features.own_prs.run_claude_code", return_value="done"), \
             patch("features.own_prs._commit_fix", return_value=(True, "")), \
             patch("features.own_prs.comments") as mock_comments, \
             patch("features.own_prs.log.emit"):
            ok, reason = own_prs.fix_comments_batch(
                self._config(tmp_path), self._payload(ids=("10",)),
            )

        assert ok is True and reason is None
        platform.resolve_comment.assert_not_called()
        mock_comments.mark_comment_processed.assert_called_once()

    def test_provider_failure_does_not_spend_the_fix_budget(self, tmp_path):
        """A provider outage is not a verdict on the comment.

        run_claude_code returns None for a guard block, a timeout, and a
        non-zero exit alike, so the caller cannot tell a two-second API error
        from a model that read the code and gave up. Counting the outage as a
        failed attempt burns the retry budget in minutes and abandons the
        comment for good."""
        platform = MagicMock()
        platform.get_pr_comments.return_value = [
            make_comment(id=10, author_id="r1", body="Fix this"),
        ]

        with patch("features.own_prs.make_platform", return_value=platform), \
             patch("features.own_prs._ensure_worktree", return_value=tmp_path), \
             patch("features.own_prs.run_claude_code", return_value=None), \
             patch("features.own_prs.comments") as mock_comments, \
             patch("features.own_prs.log.emit") as mock_emit:
            ok, reason = own_prs.fix_comments_batch(self._config(tmp_path), self._payload(ids=("10",)))

        assert ok is False
        mock_comments.mark_comment_error.assert_not_called()
        mock_comments.mark_comment_deferred.assert_called_once()
        assert any(call.args[0] == "pr_comment_provider_failed" for call in mock_emit.call_args_list)

    def test_no_changes_hands_all_over(self, tmp_path):
        platform = MagicMock()
        platform.get_pr_comments.return_value = [
            make_comment(id=10, author_id="r1", body="Fix this"),
            make_comment(id=11, author_id="r1", body="Fix that"),
        ]

        with patch("features.own_prs.make_platform", return_value=platform), \
             patch("features.own_prs._ensure_worktree", return_value=tmp_path), \
             patch("features.own_prs.run_claude_code", return_value="done"), \
             patch("features.own_prs._commit_fix", return_value=(False, "no changes produced")), \
             patch("features.own_prs.comments") as mock_comments, \
             patch("features.own_prs.log.emit"):
            ok, reason = own_prs.fix_comments_batch(self._config(tmp_path), self._payload())

        assert ok is False
        assert reason == "no changes produced"
        platform.push_branch.assert_not_called()
        platform.resolve_comment.assert_not_called()
        mock_comments.mark_comment_error.assert_not_called()
        assert mock_comments.mark_comment_manual.call_count == 2

    def test_skips_resolved_and_deleted_comments(self, tmp_path):
        platform = MagicMock()
        platform.get_pr_comments.return_value = [
            make_comment(id=10, author_id="r1", body="Fix this", resolved=True),
        ]

        with patch("features.own_prs.make_platform", return_value=platform), \
             patch("features.own_prs._ensure_worktree", return_value=tmp_path), \
             patch("features.own_prs.run_claude_code") as mock_claude, \
             patch("features.own_prs.comments") as mock_comments, \
             patch("features.own_prs.log.emit"):
            mock_comments.unowed_comment_ids.return_value = set()
            ok, reason = own_prs.fix_comments_batch(self._config(tmp_path), self._payload(ids=("10", "99")))

        assert ok is True
        assert reason == "nothing left to fix"
        mock_claude.assert_not_called()
        platform.push_branch.assert_not_called()
        mock_comments.mark_comment_processed.assert_called_once()
        mock_comments.mark_comment_deleted.assert_called_once()

    def test_partial_resolve_failure(self, tmp_path):
        platform = MagicMock()
        platform.get_pr_comments.return_value = [
            make_comment(id=10, author_id="r1", body="Fix this"),
            make_comment(id=11, author_id="r1", body="Fix that"),
        ]
        platform.push_branch.return_value = {"ok": True}
        platform.resolve_comment.side_effect = [
            {"status": "resolved"},
            {"status": "error", "detail": "boom"},
        ]

        with patch("features.own_prs.make_platform", return_value=platform), \
             patch("features.own_prs._ensure_worktree", return_value=tmp_path), \
             patch("features.own_prs.run_claude_code", return_value="done"), \
             patch("features.own_prs._commit_fix", return_value=(True, "")), \
             patch("features.own_prs.comments") as mock_comments, \
             patch("features.own_prs.log.emit"):
            ok, reason = own_prs.fix_comments_batch(self._config(tmp_path), self._payload())

        assert ok is False
        assert reason == "resolve failed"
        mock_comments.mark_comment_processed.assert_called_once()
        mock_comments.mark_comment_error.assert_called_once()


class TestCommitFix:
    def _init_repo(self, path):
        import subprocess
        path.mkdir()
        subprocess.run(["git", "init", "-q"], cwd=str(path), check=True)
        subprocess.run(["git", "config", "user.email", "t@t"], cwd=str(path), check=True)
        subprocess.run(["git", "config", "user.name", "t"], cwd=str(path), check=True)
        (path / "a.txt").write_text("one\n")
        subprocess.run(["git", "add", "-A"], cwd=str(path), check=True)
        subprocess.run(["git", "commit", "-q", "-m", "base"], cwd=str(path), check=True)
        return path

    def test_a_clean_worktree_runs_and_commits(self, tmp_path):
        """The control: the same call on a clean worktree reaches the agent
        and commits what the agent wrote."""
        import subprocess
        repo = self._init_repo(tmp_path / "repo")
        config = {"_state_dir": tmp_path, "_base_url": "http://base", "job": {"key": "test"}}
        platform = MagicMock()
        platform.push_branch.return_value = {"ok": True}
        platform.resolve_comment.return_value = {"status": "resolved"}

        def claude(*args, **kwargs):
            (repo / "a.txt").write_text("two\n")
            return "done"

        with patch("features.own_prs.make_platform", return_value=platform), \
             patch("features.own_prs._ensure_worktree", return_value=repo), \
             patch("features.own_prs.run_claude_code", side_effect=claude), \
             patch("core.commit_message.run_haiku", return_value="rename the field"), \
             patch("features.own_prs.comments"), \
             patch("features.own_prs.log"):
            ok, reason = own_prs.fix_comment(config, {
                "pr": {"repo": "r", "id": 1, "url": "http://pr/1", "branch": "b"},
                "comment": {"id": 9, "body": "rename this", "path": "a.txt", "line": 1},
            })

        assert ok is True, reason
        msg = subprocess.run(["git", "log", "-1", "--format=%s"], cwd=str(repo),
                             capture_output=True, text=True).stdout
        assert msg.strip() == "fix: rename the field"

    def test_clean_worktree_reports_no_changes(self, tmp_path):
        repo = self._init_repo(tmp_path / "repo")

        ok, reason = own_prs._commit_fix(repo, "fix: address review comment on a.txt")

        assert ok is False
        assert reason == "no changes produced"

    def test_context_replaces_the_generic_subject(self, tmp_path):
        import subprocess
        repo = self._init_repo(tmp_path / "repo")
        (repo / "a.txt").write_text("two\n")

        with patch("core.commit_message.run_haiku", return_value="Raise the retry ceiling to three"):
            ok, reason = own_prs._commit_fix(
                repo, "fix: address review comment on a.txt", context="raise the retry ceiling")

        assert ok is True
        assert reason == ""
        msg = subprocess.run(["git", "log", "-1", "--format=%s"], cwd=str(repo),
                             capture_output=True, text=True).stdout.strip()
        assert msg == "fix: raise the retry ceiling to three"

    def test_no_context_keeps_the_given_message(self, tmp_path):
        import subprocess
        repo = self._init_repo(tmp_path / "repo")
        (repo / "a.txt").write_text("two\n")

        with patch("core.commit_message.run_haiku") as haiku:
            ok, _ = own_prs._commit_fix(repo, "fix: address review comment on a.txt")

        assert ok is True
        haiku.assert_not_called()
        msg = subprocess.run(["git", "log", "-1", "--format=%s"], cwd=str(repo),
                             capture_output=True, text=True).stdout.strip()
        assert msg == "fix: address review comment on a.txt"


class TestCommitFixAgentCommittedItself:
    """Observed live on a pull request (2026-09-08): review comments 5577340566
    and 5577373733 were fixed four times and abandoned four times. Each
    fix run committed its own work inside the worktree (db8e2df8, b6692376,
    57188856, 52bb95d0), so `add -A` plus `diff --cached --quiet` found a
    clean index, `_commit_fix` returned "no changes produced", the push never
    ran, and the next poll hard-reset the worktree to origin and threw the
    commit away. error_count reached 4, passed MAX_COMMENT_RETRIES, and the
    comments were abandoned with the fix never delivered."""

    def _init_repo(self, path):
        import subprocess
        path.mkdir()
        subprocess.run(["git", "init", "-q"], cwd=str(path), check=True)
        subprocess.run(["git", "config", "user.email", "t@t"], cwd=str(path), check=True)
        subprocess.run(["git", "config", "user.name", "t"], cwd=str(path), check=True)
        subprocess.run(["git", "config", "commit.gpgsign", "false"], cwd=str(path), check=True)
        (path / "a.txt").write_text("one\n")
        subprocess.run(["git", "add", "-A"], cwd=str(path), check=True)
        subprocess.run(["git", "commit", "-q", "-m", "base"], cwd=str(path), check=True)
        return path

    def _head(self, repo):
        import subprocess
        return subprocess.run(["git", "rev-parse", "HEAD"], cwd=str(repo),
                              capture_output=True, text=True, check=True).stdout.strip()

    def test_self_committed_fix_is_accepted(self, tmp_path):
        import subprocess
        repo = self._init_repo(tmp_path / "repo")
        head_before = self._head(repo)
        (repo / "a.txt").write_text("two\n")
        subprocess.run(["git", "add", "-A"], cwd=str(repo), check=True)
        subprocess.run(["git", "commit", "-q", "-m", "fix: agent committed this itself"],
                       cwd=str(repo), check=True)

        ok, reason = own_prs._commit_fix(
            repo, "fix: address review comment on a.txt", head_before=head_before)

        assert ok is True
        assert reason == ""
        assert self._head(repo) != head_before

    def test_clean_worktree_and_unmoved_head_still_reports_no_changes(self, tmp_path):
        repo = self._init_repo(tmp_path / "repo")

        ok, reason = own_prs._commit_fix(
            repo, "fix: address review comment on a.txt", head_before=self._head(repo))

        assert ok is False
        assert reason == "no changes produced"

    def test_unreadable_head_before_reports_no_changes(self, tmp_path):
        repo = self._init_repo(tmp_path / "repo")

        ok, reason = own_prs._commit_fix(
            repo, "fix: address review comment on a.txt", head_before="")

        assert ok is False
        assert reason == "no changes produced"

    def test_a_base_merge_moving_head_is_not_a_fix(self, tmp_path):
        """These worktrees are reused across features and across processes, so
        a base-branch merge can move HEAD while the fix agent runs. A moved
        HEAD alone would push the merge and report the comment answered."""
        import subprocess
        repo = self._init_repo(tmp_path / "repo")
        subprocess.run(["git", "checkout", "-q", "-b", "base"], cwd=str(repo), check=True)
        (repo / "b.txt").write_text("base work\n")
        subprocess.run(["git", "add", "-A"], cwd=str(repo), check=True)
        subprocess.run(["git", "commit", "-q", "-m", "base work"], cwd=str(repo), check=True)
        subprocess.run(["git", "checkout", "-q", "-"], cwd=str(repo), check=True)
        head_before = self._head(repo)
        subprocess.run(["git", "merge", "-q", "--no-ff", "-m", "Merge base", "base"],
                       cwd=str(repo), check=True)

        ok, reason = own_prs._commit_fix(
            repo, "fix: address review comment on a.txt", head_before=head_before)

        assert self._head(repo) != head_before
        assert ok is False
        assert reason == "no changes produced"

    def test_another_pollers_reset_moving_head_is_not_a_fix(self, tmp_path):
        import subprocess
        repo = self._init_repo(tmp_path / "repo")
        (repo / "a.txt").write_text("two\n")
        subprocess.run(["git", "add", "-A"], cwd=str(repo), check=True)
        subprocess.run(["git", "commit", "-q", "-m", "landed elsewhere"],
                       cwd=str(repo), check=True)
        ahead = self._head(repo)
        subprocess.run(["git", "reset", "-q", "--hard", "HEAD~1"], cwd=str(repo), check=True)
        head_before = self._head(repo)
        subprocess.run(["git", "reset", "-q", "--hard", ahead], cwd=str(repo), check=True)

        ok, reason = own_prs._commit_fix(
            repo, "fix: address review comment on a.txt", head_before=head_before)

        assert self._head(repo) != head_before
        assert ok is False
        assert reason == "no changes produced"

    def test_a_self_commit_the_agent_then_reset_over_is_accepted(self, tmp_path):
        """`reset --hard HEAD` after committing leaves HEAD on the agent's own
        commit and a clean tree. Reading only the newest reflog entry would see
        the reset and discard a delivered fix."""
        import subprocess
        repo = self._init_repo(tmp_path / "repo")
        head_before = self._head(repo)
        (repo / "a.txt").write_text("two\n")
        subprocess.run(["git", "add", "-A"], cwd=str(repo), check=True)
        subprocess.run(["git", "commit", "-q", "-m", "fix: real work"],
                       cwd=str(repo), check=True)
        committed = self._head(repo)
        subprocess.run(["git", "reset", "-q", "--hard", "HEAD"], cwd=str(repo), check=True)

        ok, reason = own_prs._commit_fix(
            repo, "fix: address review comment on a.txt", head_before=head_before)

        assert self._head(repo) == committed
        assert ok is True
        assert reason == ""

    def test_an_amended_commit_is_accepted(self, tmp_path):
        import subprocess
        repo = self._init_repo(tmp_path / "repo")
        head_before = self._head(repo)
        (repo / "a.txt").write_text("two\n")
        subprocess.run(["git", "add", "-A"], cwd=str(repo), check=True)
        subprocess.run(["git", "commit", "-q", "-m", "fix: first pass"],
                       cwd=str(repo), check=True)
        (repo / "a.txt").write_text("three\n")
        subprocess.run(["git", "add", "-A"], cwd=str(repo), check=True)
        subprocess.run(["git", "commit", "-q", "--amend", "-m", "fix: second pass"],
                       cwd=str(repo), check=True)

        ok, reason = own_prs._commit_fix(
            repo, "fix: address review comment on a.txt", head_before=head_before)

        assert ok is True
        assert reason == ""

    def test_a_base_merge_over_the_agents_own_commit_is_accepted(self, tmp_path):
        """An agent that commits and then runs `git pull` leaves a merge on
        top of its own commit. Reading only the commit HEAD points at sees the
        merge, discards a delivered fix, and the next reset destroys it."""
        import subprocess
        repo = self._init_repo(tmp_path / "repo")
        subprocess.run(["git", "checkout", "-q", "-b", "base"], cwd=str(repo), check=True)
        (repo / "b.txt").write_text("base work\n")
        subprocess.run(["git", "add", "-A"], cwd=str(repo), check=True)
        subprocess.run(["git", "commit", "-q", "-m", "base work"], cwd=str(repo), check=True)
        subprocess.run(["git", "checkout", "-q", "-"], cwd=str(repo), check=True)
        head_before = self._head(repo)
        (repo / "a.txt").write_text("two\n")
        subprocess.run(["git", "add", "-A"], cwd=str(repo), check=True)
        subprocess.run(["git", "commit", "-q", "-m", "fix: real work"],
                       cwd=str(repo), check=True)
        committed = self._head(repo)
        subprocess.run(["git", "merge", "-q", "--no-ff", "-m", "Merge base", "base"],
                       cwd=str(repo), check=True)

        ok, reason = own_prs._commit_fix(
            repo, "fix: address review comment on a.txt", head_before=head_before)

        assert ok is True
        assert reason == ""
        parents = subprocess.run(["git", "rev-list", "--first-parent", "-2", "HEAD"],
                                 cwd=str(repo), capture_output=True, text=True,
                                 check=True).stdout.split()
        assert committed in parents

    def test_an_amend_of_the_published_starting_commit_is_not_a_fix(self, tmp_path):
        """Rewriting the commit the run started from abandons it, so the push
        that would publish the rewrite is not a fast-forward. Reporting a fix
        here spends the retry on a push git will refuse."""
        import subprocess
        repo = self._init_repo(tmp_path / "repo")
        head_before = self._head(repo)
        (repo / "a.txt").write_text("two\n")
        subprocess.run(["git", "add", "-A"], cwd=str(repo), check=True)
        subprocess.run(["git", "commit", "-q", "--amend", "-m", "fix: rewrote the tip"],
                       cwd=str(repo), check=True)

        ok, reason = own_prs._commit_fix(
            repo, "fix: address review comment on a.txt", head_before=head_before)

        assert self._head(repo) != head_before
        assert ok is False
        assert reason == "no changes produced"

    def test_a_reverted_fix_is_not_a_fix(self, tmp_path):
        """Committing a fix and then reverting it ends where the run started.
        Counting the commit would push a change and its undo and report the
        review comment answered."""
        import subprocess
        repo = self._init_repo(tmp_path / "repo")
        head_before = self._head(repo)
        (repo / "a.txt").write_text("two\n")
        subprocess.run(["git", "add", "-A"], cwd=str(repo), check=True)
        subprocess.run(["git", "commit", "-q", "-m", "fix: real work"],
                       cwd=str(repo), check=True)
        subprocess.run(["git", "revert", "--no-edit", "HEAD"], cwd=str(repo),
                       check=True, capture_output=True)

        ok, reason = own_prs._commit_fix(
            repo, "fix: address review comment on a.txt", head_before=head_before)

        assert self._head(repo) != head_before
        assert ok is False
        assert reason == "no changes produced"

    def test_head_before_as_a_merges_second_parent_is_not_a_fix(self, tmp_path):
        """A merge made on a side line carries `head_before` as its second
        parent. HEAD is then an ancestor's descendant without continuing the
        line this run started on, and the commits it added are someone
        else's."""
        import subprocess
        repo = self._init_repo(tmp_path / "repo")
        root = self._head(repo)
        (repo / "a.txt").write_text("second\n")
        subprocess.run(["git", "add", "-A"], cwd=str(repo), check=True)
        subprocess.run(["git", "commit", "-q", "-m", "second on main"],
                       cwd=str(repo), check=True)
        head_before = self._head(repo)
        subprocess.run(["git", "checkout", "-q", "-b", "side", root],
                       cwd=str(repo), check=True)
        (repo / "foreign.txt").write_text("foreign\n")
        subprocess.run(["git", "add", "-A"], cwd=str(repo), check=True)
        subprocess.run(["git", "commit", "-q", "-m", "foreign work"],
                       cwd=str(repo), check=True)
        subprocess.run(["git", "merge", "-q", "--no-ff", "-m", "Merge main", head_before],
                       cwd=str(repo), check=True)

        ok, reason = own_prs._commit_fix(
            repo, "fix: address review comment on a.txt", head_before=head_before)

        parents = subprocess.run(["git", "rev-list", "--no-walk", "--parents", "HEAD"],
                                 cwd=str(repo), capture_output=True, text=True,
                                 check=True).stdout.split()
        assert parents[2] == head_before
        assert ok is False
        assert reason == "no changes produced"

    def test_a_reverted_fix_hidden_by_a_base_merge_is_not_a_fix(self, tmp_path):
        """The run commits the fix, reverts it, then merges a base update that
        touches a different file. Comparing whole trees sees the base change
        and calls the run productive while the fix itself is gone."""
        import subprocess
        repo = self._init_repo(tmp_path / "repo")
        subprocess.run(["git", "checkout", "-q", "-b", "base"], cwd=str(repo), check=True)
        (repo / "other.txt").write_text("base work\n")
        subprocess.run(["git", "add", "-A"], cwd=str(repo), check=True)
        subprocess.run(["git", "commit", "-q", "-m", "base touches another file"],
                       cwd=str(repo), check=True)
        subprocess.run(["git", "checkout", "-q", "-"], cwd=str(repo), check=True)
        head_before = self._head(repo)
        (repo / "a.txt").write_text("two\n")
        subprocess.run(["git", "add", "-A"], cwd=str(repo), check=True)
        subprocess.run(["git", "commit", "-q", "-m", "fix: real work"],
                       cwd=str(repo), check=True)
        subprocess.run(["git", "revert", "--no-edit", "HEAD"], cwd=str(repo),
                       check=True, capture_output=True)
        subprocess.run(["git", "merge", "-q", "--no-ff", "-m", "Merge base", "base"],
                       cwd=str(repo), check=True)

        ok, reason = own_prs._commit_fix(
            repo, "fix: address review comment on a.txt", head_before=head_before)

        assert subprocess.run(["git", "diff", "--quiet", head_before, "HEAD"],
                              cwd=str(repo)).returncode == 1
        assert (repo / "a.txt").read_text() == "one\n"
        assert ok is False
        assert reason == "no changes produced"

    def test_a_committed_submodule_bump_counts_even_when_diffs_ignore_it(self, tmp_path):
        """A repository with submodules carries .gitmodules. A repo that sets
        submodule.<name>.ignore hides a committed gitlink change from
        `git diff`, so a fix that moves a dependency to a fixed revision would
        read as no change and be reset away."""
        import subprocess
        sub = self._init_repo(tmp_path / "dep")
        repo = self._init_repo(tmp_path / "repo")
        subprocess.run(["git", "-c", "protocol.file.allow=always", "submodule",
                        "add", "-q", str(sub), "lib"], cwd=str(repo), check=True,
                       capture_output=True)
        subprocess.run(["git", "commit", "-q", "-m", "add lib"], cwd=str(repo), check=True)
        subprocess.run(["git", "config", "-f", ".gitmodules", "submodule.lib.ignore", "all"],
                       cwd=str(repo), check=True)
        subprocess.run(["git", "add", ".gitmodules"], cwd=str(repo), check=True)
        subprocess.run(["git", "commit", "-q", "-m", "ignore lib in diffs"],
                       cwd=str(repo), check=True)
        (sub / "a.txt").write_text("fixed\n")
        subprocess.run(["git", "commit", "-q", "-am", "dependency fix"], cwd=str(sub), check=True)
        fixed_rev = self._head(sub)
        head_before = self._head(repo)
        subprocess.run(["git", "fetch", "-q", "origin"], cwd=str(repo / "lib"), check=True)
        subprocess.run(["git", "checkout", "-q", fixed_rev], cwd=str(repo / "lib"), check=True)
        subprocess.run(["git", "add", "--force", "lib"], cwd=str(repo), check=True)
        subprocess.run(["git", "commit", "-q", "-m", "fix: move lib to the fixed revision"],
                       cwd=str(repo), check=True)

        ok, reason = own_prs._commit_fix(
            repo, "fix: address review comment on lib", head_before=head_before)

        assert subprocess.run(["git", "diff", "--quiet", head_before, "HEAD"],
                              cwd=str(repo)).returncode == 0
        assert ok is True
        assert reason == ""

    def test_a_changed_path_is_not_read_as_a_pathspec_pattern(self, tmp_path):
        """A Next.js app router is built out of names like app/[id]/page.tsx.
        Git reads that `[id]` as a character class and `--` does not make it
        literal, so a change to app/i/page.tsx would answer for a file the
        run never touched."""
        import subprocess
        repo = self._init_repo(tmp_path / "repo")
        (repo / "app" / "[id]").mkdir(parents=True)
        (repo / "app" / "i").mkdir(parents=True)
        (repo / "app" / "[id]" / "page.tsx").write_text("route\n")
        (repo / "app" / "i" / "page.tsx").write_text("other\n")
        subprocess.run(["git", "add", "-A"], cwd=str(repo), check=True)
        subprocess.run(["git", "commit", "-q", "-m", "routes"], cwd=str(repo), check=True)
        subprocess.run(["git", "checkout", "-q", "-b", "base"], cwd=str(repo), check=True)
        (repo / "app" / "i" / "page.tsx").write_text("base changed this\n")
        subprocess.run(["git", "commit", "-q", "-am", "base changes the other route"],
                       cwd=str(repo), check=True)
        subprocess.run(["git", "checkout", "-q", "-"], cwd=str(repo), check=True)
        head_before = self._head(repo)
        (repo / "app" / "[id]" / "page.tsx").write_text("fixed\n")
        subprocess.run(["git", "commit", "-q", "-am", "fix: the id route"],
                       cwd=str(repo), check=True)
        subprocess.run(["git", "revert", "--no-edit", "HEAD"], cwd=str(repo),
                       check=True, capture_output=True)
        subprocess.run(["git", "merge", "-q", "--no-ff", "-m", "Merge base", "base"],
                       cwd=str(repo), check=True)

        ok, reason = own_prs._commit_fix(
            repo, "fix: address review comment", head_before=head_before)

        assert (repo / "app" / "[id]" / "page.tsx").read_text() == "route\n"
        assert ok is False
        assert reason == "no changes produced"

    def test_a_fix_amended_into_a_merge_is_accepted(self, tmp_path):
        """An agent that merges the base, edits the code and runs
        `git commit --amend` puts the fix into the merge commit itself. That
        writes `commit (amend):`, unlike finalising a merge, so the fix is that
        commit's own content and reading no paths for it would discard it."""
        import subprocess
        repo = self._init_repo(tmp_path / "repo")
        subprocess.run(["git", "checkout", "-q", "-b", "base"], cwd=str(repo), check=True)
        (repo / "b.txt").write_text("base work\n")
        subprocess.run(["git", "add", "-A"], cwd=str(repo), check=True)
        subprocess.run(["git", "commit", "-q", "-m", "base work"], cwd=str(repo), check=True)
        subprocess.run(["git", "checkout", "-q", "-"], cwd=str(repo), check=True)
        head_before = self._head(repo)
        subprocess.run(["git", "merge", "-q", "--no-ff", "-m", "Merge base", "base"],
                       cwd=str(repo), check=True)
        (repo / "a.txt").write_text("fixed\n")
        subprocess.run(["git", "add", "-A"], cwd=str(repo), check=True)
        subprocess.run(["git", "commit", "-q", "--amend", "--no-edit"],
                       cwd=str(repo), check=True)

        ok, reason = own_prs._commit_fix(
            repo, "fix: address review comment on a.txt", head_before=head_before)

        subject = subprocess.run(["git", "reflog", "-1", "--format=%gs"], cwd=str(repo),
                                 capture_output=True, text=True, check=True).stdout
        assert subject.startswith("commit (amend):")
        assert (repo / "a.txt").read_text() == "fixed\n"
        assert ok is True
        assert reason == ""

    def test_batch_pushes_a_self_committed_fix(self, tmp_path):
        import subprocess
        repo = self._init_repo(tmp_path / "worktree")

        def fake_run_claude_code(*a, **kw):
            (repo / "a.txt").write_text("two\n")
            subprocess.run(["git", "add", "-A"], cwd=str(repo), check=True)
            subprocess.run(["git", "commit", "-q", "-m", "fix: agent committed this itself"],
                           cwd=str(repo), check=True)
            return "done"

        platform = MagicMock()
        platform.get_pr_comments.return_value = [
            make_comment(id=10, author_id="r1", body="Fix this"),
        ]
        platform.push_branch.return_value = {"ok": True}
        platform.resolve_comment.return_value = {"status": "resolved"}

        config = {"job": {"key": "test"}, "_base_url": "http://x", "_state_dir": tmp_path}
        payload = {"pr": make_pr(), "comment_ids": ["10"]}

        with patch("features.own_prs.make_platform", return_value=platform), \
             patch("features.own_prs._ensure_worktree", return_value=repo), \
             patch("features.own_prs.run_claude_code", side_effect=fake_run_claude_code), \
             patch("features.own_prs.comments") as mock_comments, \
             patch("features.own_prs.log.emit"):
            mock_comments.unowed_comment_ids.return_value = set()
            ok, reason = own_prs.fix_comments_batch(config, payload)

        assert ok is True
        assert reason is None
        platform.push_branch.assert_called_once()
        mock_comments.mark_comment_error.assert_not_called()
        mock_comments.mark_comment_processed.assert_called_once()


class TestEnsureWorktree:
    def test_uses_correct_repo(self, tmp_path):
        repo_a = tmp_path / "repo-a"
        repo_b = tmp_path / "repo-b"
        repo_a.mkdir(); repo_b.mkdir()

        config = {"_state_dir": tmp_path, "workspace": {"base_branch": "main"}}
        repos = [{"name": "repo-a", "path": repo_a}, {"name": "repo-b", "path": repo_b}]
        pr = make_pr(repo="repo-b", branch="fix/thing")

        calls = []
        def fake_run(cmd, *a, **kw):
            calls.append((cmd, kw.get("cwd", "")))
            return MagicMock(returncode=0, stdout=b"", stderr=b"")

        with patch("features.own_prs.get_repos", return_value=repos), \
             patch("features.own_prs.subprocess.run", side_effect=fake_run):
            own_prs._ensure_worktree(config, pr)

        for cmd, cwd in calls:
            assert str(repo_a) not in str(cwd)

    def test_no_repos_returns_none(self, tmp_path):
        config = {"_state_dir": tmp_path}
        pr = make_pr()
        with patch("features.own_prs.get_repos", return_value=[]):
            assert own_prs._ensure_worktree(config, pr) is None

    def test_no_matching_repo_returns_none(self, tmp_path):
        config = {"_state_dir": tmp_path}
        pr = make_pr(repo="nonexistent")
        with patch("features.own_prs.get_repos", return_value=[{"name": "other", "path": "/x"}]):
            assert own_prs._ensure_worktree(config, pr) is None


class TestTicketOwnership:
    def _config(self, tmp_path, review_prs=True):
        return {"_state_dir": tmp_path, "_base_url": "http://base",
                "job": {"key": "test", "platform": "github"},
                "features": {"review_prs": review_prs},
                "github": {"user": "me-gh"}, "workspace": {"repos": []}}

    def _run_check(self, tmp_path, tickets, review_prs=True, ci_attempts=None):
        platform = MagicMock()
        platform.list_my_open_prs.return_value = [
            make_pr(repo="svc", id=171, updated_on=datetime.now(timezone.utc).isoformat())]
        pr_state = {"svc/170": {"ticket_key": "LSC-51", "ci_fix_attempts": ci_attempts}} if ci_attempts else {}

        def load(module):
            return tickets if module == "tickets" else pr_state

        with patch("features.own_prs.make_platform", return_value=platform), \
             patch("features.own_prs.state.load", side_effect=load), \
             patch("features.own_prs.state.save") as mock_save, \
             patch("features.own_prs._cache_pr_metadata"), \
             patch("features.own_prs._check_comments") as mock_comments, \
             patch("features.own_prs._check_base_fresh") as mock_base, \
             patch("features.own_prs._check_ci") as mock_ci, \
             patch("features.own_prs._check_stale"):
            own_prs.check(self._config(tmp_path, review_prs))
        return {"comments": mock_comments, "base": mock_base, "ci": mock_ci, "save": mock_save}

    def test_ticket_owned_pr_is_named(self):
        tickets = {"LSC-51": {"prs": [{"repo": "svc", "id": 171}]}}
        with patch("features.own_prs.state.load", return_value=tickets):
            assert own_prs._ticket_owns({"repo": "svc", "id": 171}) == "LSC-51"
            assert own_prs._ticket_owns({"repo": "svc", "id": 172}) == ""
            assert own_prs._ticket_owns({"repo": "other", "id": 171}) == ""

    def test_a_ticket_pr_runs_every_step_with_the_ticket_flag(self, tmp_path):
        calls = self._run_check(tmp_path, {"LSC-51": {"prs": [{"repo": "svc", "id": 171}]}})
        assert calls["comments"].call_args.kwargs["ticket_key"] == "LSC-51"
        assert calls["base"].call_args.kwargs["ticket_key"] == "LSC-51"
        calls["ci"].assert_called_once()
        saved = calls["save"].call_args[0][1]
        assert saved["svc/171"]["ticket_key"] == "LSC-51"

    def test_untracked_pr_runs_every_step(self, tmp_path):
        calls = self._run_check(tmp_path, {})
        assert calls["comments"].call_args.kwargs["ticket_key"] is None
        calls["base"].assert_called_once()
        calls["ci"].assert_called_once()

    def test_without_review_prs_only_ticket_prs_are_driven(self, tmp_path):
        calls = self._run_check(tmp_path, {}, review_prs=False)
        calls["comments"].assert_not_called()
        calls = self._run_check(tmp_path, {"LSC-51": {"prs": [{"repo": "svc", "id": 171}]}},
                                review_prs=False)
        calls["comments"].assert_called_once()

    def test_the_ci_budget_is_shared_by_the_prs_of_one_ticket(self, tmp_path):
        calls = self._run_check(tmp_path, {"LSC-51": {"prs": [{"repo": "svc", "id": 171},
                                                              {"repo": "svc", "id": 170}]}},
                                ci_attempts=1)
        assert calls["ci"].call_args.kwargs["budget_used"] == 1


class TestWorktreeLockIsShared:
    """`add_or_reuse_worktree` hands out whichever worktree already holds the
    branch, so own_prs and pr_autofix can be given the same directory for the
    same PR. A lock registry per feature would let both enter it at once."""

    def test_both_features_take_the_same_lock_for_one_pr(self):
        from features import pr_autofix
        import core.git_util as git_util

        assert own_prs._worktree_lock("raven/4561") is pr_autofix._worktree_lock("raven/4561")
        assert own_prs._worktree_lock("raven/4561") is git_util.worktree_lock("raven/4561")
        assert own_prs._worktree_lock("raven/4561") is not own_prs._worktree_lock("raven/4562")


class TestBotRewriteLoop:
    """A CI reporter edits one comment on every run. Answering each rewrite
    pushes a commit, the push starts the next run, and the run rewrites the
    comment again, so the PR collects commits it never asked for."""

    def _run(self, comment, answered, tmp_path):
        platform = MagicMock()
        platform.get_pr_comments.return_value = [comment]
        config = {"_state_dir": tmp_path, "bitbucket": {"user_account_id": "me"},
                  "workspace": {"repos": []}}
        with patch("features.own_prs.comments") as mock_comments, \
             patch("features.own_prs.run_balanced",
                   return_value='{"results": [{"id": 0, "actionable": true, "reason": "clear"}]}'), \
             patch("features.own_prs.q.enqueue_job"), \
             patch("features.own_prs.log"):
            mock_comments.has_comment_state.return_value = True
            mock_comments.unowed_comment_ids.return_value = set()
            mock_comments.answered_comment_ids.return_value = answered
            mock_comments.fetch_and_detect_comments.return_value = {"new": [], "edited": [comment]}
            mock_comments.get_unprocessed_comments.return_value = []
            mock_comments.get_deferred_comments.return_value = []
            own_prs._check_comments(config, "test", platform, make_pr(), "http://base", seen={})
        return mock_comments

    def _bot_report(self):
        return make_comment(
            id=90, author_id="github-actions[bot]", author_is_bot=True,
            comment_kind="issue_comment", resolvable=False,
            body="## LLM eval judge report\nbrief: FAIL",
            created_at=datetime.now(timezone.utc).isoformat(),
            updated_at=datetime.now(timezone.utc).isoformat(),
        )

    def test_rewrite_of_an_answered_bot_comment_is_not_queued_again(self, tmp_path):
        mock_comments = self._run(self._bot_report(), {"90"}, tmp_path)
        mock_comments.mark_comment_deferred.assert_not_called()
        assert mock_comments.mark_comment_seen.call_args.args[3] == "90"

    def test_a_bot_comment_frshty_has_not_answered_is_still_queued(self, tmp_path):
        mock_comments = self._run(self._bot_report(), set(), tmp_path)
        assert mock_comments.mark_comment_deferred.call_args.args[3] == "90"

    def test_a_bot_comment_settled_without_a_push_is_still_queued(self, tmp_path):
        """A bot placeholder read as needing no change, then rewritten with a
        real finding, is new feedback: nothing was ever written for it."""
        mock_comments = self._run(self._bot_report(), set(), tmp_path)
        assert mock_comments.answered_comment_ids.called
        assert mock_comments.mark_comment_deferred.call_args.args[3] == "90"

    def test_a_persons_edit_of_an_answered_comment_is_still_queued(self, tmp_path):
        human = make_comment(
            id=91, author_id="reviewer1", body="Actually, rename this too",
            created_at=datetime.now(timezone.utc).isoformat(),
            updated_at=datetime.now(timezone.utc).isoformat(),
        )
        mock_comments = self._run(human, {"91"}, tmp_path)
        assert mock_comments.mark_comment_deferred.call_args.args[3] == "91"


class TestCiFixBudget:
    """Every fix push leaves the checks queued for minutes. Refunding the
    budget on that window lets the fixer run forever against a check that
    keeps failing."""

    def _seen_after(self, checks, tmp_path):
        platform = MagicMock()
        platform.get_pr_checks.return_value = checks
        seen = {"ci_fix_attempts": 2, "ci_cap_emitted": True, "ci_fix_sha": "abc"}
        own_prs._check_ci({"_state_dir": tmp_path}, platform, make_pr(), seen, "http://base")
        return seen

    def test_pending_checks_do_not_refund_the_budget(self, tmp_path):
        seen = self._seen_after([{"state": "SUCCESS", "name": "lint"},
                                 {"state": "QUEUED", "name": "evals"}], tmp_path)
        assert seen["ci_fix_attempts"] == 2
        assert "ci_fix_sha" not in seen

    def test_an_empty_check_list_does_not_refund_the_budget(self, tmp_path):
        assert self._seen_after([], tmp_path)["ci_fix_attempts"] == 2

    def test_a_green_pr_refunds_the_budget(self, tmp_path):
        seen = self._seen_after([{"state": "SUCCESS", "name": "lint"}], tmp_path)
        assert "ci_fix_attempts" not in seen
        assert "ci_cap_emitted" not in seen


class TestUnrelatedCheckRecord:
    """A base sync gives the PR a new head every hour and a new head re-opens
    triage, so a flaky check gets judged again and again until one roll says
    the PR caused it."""

    def _platform(self, checks):
        platform = MagicMock()
        platform.get_pr_checks.return_value = checks
        return platform

    def _triage(self, platform, seen, tmp_path, head="head1"):
        worktree = tmp_path / "wt"
        worktree.mkdir(exist_ok=True)
        with patch("features.own_prs._ensure_worktree", return_value=worktree), \
             patch("features.own_prs.subprocess.run") as mock_run, \
             patch("features.pr_ci.triage_and_fix_pr",
                   return_value={"result": "unrelated", "attempts": 0,
                                 "failed_names": ["evals"], "reason": "flaky"}) as mock_triage, \
             patch("features.own_prs.log.emit"):
            mock_run.return_value = MagicMock(returncode=0, stdout=f"{head}\n")
            own_prs._check_ci({"_state_dir": tmp_path}, platform, make_pr(), seen, "http://base")
        return mock_triage

    def test_a_check_already_read_as_unrelated_is_not_judged_again(self, tmp_path):
        platform = self._platform([{"state": "FAILURE", "name": "evals"}])
        seen = {"ci_unrelated_checks": ["evals"], "ci_unrelated_head": "head1"}
        assert not self._triage(platform, seen, tmp_path).called

    def test_a_base_merge_head_keeps_the_verdict(self, tmp_path):
        platform = self._platform([{"state": "FAILURE", "name": "evals"}])
        seen = {"ci_unrelated_checks": ["evals"], "ci_unrelated_head": "head0",
                "base_merge_pending": True}
        assert not self._triage(platform, seen, tmp_path).called
        assert seen["ci_unrelated_head"] == "head1"

    def test_any_other_new_head_earns_a_fresh_reading(self, tmp_path):
        platform = self._platform([{"state": "FAILURE", "name": "evals"}])
        seen = {"ci_unrelated_checks": ["evals"], "ci_unrelated_head": "head0"}
        assert self._triage(platform, seen, tmp_path).called

    def test_a_new_failing_check_still_reaches_triage(self, tmp_path):
        platform = self._platform([{"state": "FAILURE", "name": "evals"},
                                   {"state": "FAILURE", "name": "lint"}])
        seen = {"ci_unrelated_checks": ["evals"], "ci_unrelated_head": "head1"}
        assert self._triage(platform, seen, tmp_path).called

    def test_an_unrelated_verdict_is_recorded(self, tmp_path):
        platform = self._platform([{"state": "FAILURE", "name": "evals"}])
        seen = {}
        worktree = tmp_path / "wt"
        worktree.mkdir()
        with patch("features.own_prs._ensure_worktree", return_value=worktree), \
             patch("features.own_prs.subprocess.run") as mock_run, \
             patch("features.pr_ci.triage_and_fix_pr",
                   return_value={"result": "unrelated", "attempts": 0,
                                 "failed_names": ["evals"], "reason": "flaky"}), \
             patch("features.own_prs.log.emit"):
            mock_run.return_value = MagicMock(returncode=0, stdout="head1\n")
            own_prs._check_ci({"_state_dir": tmp_path}, platform, make_pr(), seen, "http://base")
        assert seen["ci_unrelated_checks"] == ["evals"]

    def test_a_capped_head_is_triaged_once(self, tmp_path):
        platform = self._platform([{"state": "FAILURE", "name": "evals"}])
        seen = {"ci_fix_attempts": 2}
        worktree = tmp_path / "wt"
        worktree.mkdir()
        with patch("features.own_prs._ensure_worktree", return_value=worktree), \
             patch("features.own_prs.subprocess.run") as mock_run, \
             patch("features.pr_ci.triage_and_fix_pr",
                   return_value={"result": "capped", "attempts": 2,
                                 "failed_names": ["evals"]}) as mock_triage, \
             patch("features.own_prs.log.emit"):
            mock_run.return_value = MagicMock(returncode=0, stdout="head1\n")
            own_prs._check_ci({"_state_dir": tmp_path}, platform, make_pr(), seen, "http://base")
            own_prs._check_ci({"_state_dir": tmp_path}, platform, make_pr(), seen, "http://base")
        assert mock_triage.call_count == 1
        assert seen["ci_cap_emitted"] is True

    def test_a_failed_triage_at_the_cap_is_not_retried_on_the_same_head(self, tmp_path):
        platform = self._platform([{"state": "FAILURE", "name": "evals"}])
        seen = {"ci_fix_attempts": 2}
        worktree = tmp_path / "wt"
        worktree.mkdir()
        with patch("features.own_prs._ensure_worktree", return_value=worktree), \
             patch("features.own_prs.subprocess.run") as mock_run, \
             patch("features.pr_ci.triage_and_fix_pr",
                   return_value={"result": "haiku_empty", "attempts": 2,
                                 "failed_names": ["evals"]}) as mock_triage, \
             patch("features.own_prs.log.emit"):
            mock_run.return_value = MagicMock(returncode=0, stdout="head1\n")
            own_prs._check_ci({"_state_dir": tmp_path}, platform, make_pr(), seen, "http://base")
            own_prs._check_ci({"_state_dir": tmp_path}, platform, make_pr(), seen, "http://base")
        assert mock_triage.call_count == 1

    def test_a_recovered_check_is_forgotten(self, tmp_path):
        platform = self._platform([{"state": "SUCCESS", "name": "evals"},
                                   {"state": "FAILURE", "name": "lint"}])
        seen = {"ci_unrelated_checks": ["evals"]}
        with patch("features.own_prs._ensure_worktree", return_value=None):
            own_prs._check_ci({"_state_dir": tmp_path}, platform, make_pr(), seen, "http://base")
        assert seen["ci_unrelated_checks"] == []


class TestCachePrMetadata:
    def test_the_ci_state_is_cached(self):
        platform = MagicMock()
        platform.get_pr_info.return_value = {"approvers": ["Prain"]}
        platform.get_pr_checks.return_value = [{"name": "test", "state": "SUCCESS"}]
        seen = {}
        own_prs._cache_pr_metadata(platform, make_pr(), seen)
        assert seen["ci"] == "passing"
        assert seen["approvers"] == ["Prain"]

    def test_a_failed_checks_fetch_reads_as_unknown(self):
        platform = MagicMock()
        platform.get_pr_info.return_value = {}
        platform.get_pr_checks.side_effect = RuntimeError("boom")
        seen = {}
        own_prs._cache_pr_metadata(platform, make_pr(), seen)
        assert seen["ci"] == "unknown"

    @pytest.mark.parametrize("check_state", ["ERROR", "ACTION_REQUIRED", "STARTUP_FAILURE", "STALE"])
    def test_a_check_state_outside_the_allowlist_is_not_passing(self, check_state):
        platform = MagicMock()
        platform.get_pr_info.return_value = {"approvers": ["Prain"]}
        platform.get_pr_checks.return_value = [{"name": "test", "state": "SUCCESS"},
                                               {"name": "lint", "state": check_state}]
        seen = {}
        own_prs._cache_pr_metadata(platform, make_pr(), seen)
        assert seen["ci"] == "unknown"


class TestPrWorktreeIsOwned:
    """Observed on a monorepo PR (2026-10-22): an agent's task worktree held the
    PR branch with uncommitted edits. _ensure_worktree handed that worktree to
    the base sync, which refused the dirty tree on every base move, so the PR
    stayed in conflict."""

    def _repo(self, tmp_path):
        seed = tmp_path / "seed"
        subprocess.run(["git", "init", "-q", "-b", "main", str(seed)], check=True)
        (seed / "a.py").write_text("one\n")
        subprocess.run(["git", "-C", str(seed), "add", "-A"], check=True)
        subprocess.run(["git", "-C", str(seed), "-c", "user.email=t@t", "-c", "user.name=t",
                        "commit", "-q", "-m", "base"], check=True)
        subprocess.run(["git", "-C", str(seed), "branch", "fix/thing"], check=True)
        origin = tmp_path / "origin.git"
        subprocess.run(["git", "clone", "-q", "--bare", str(seed), str(origin)], check=True)
        repo = tmp_path / "repo"
        subprocess.run(["git", "clone", "-q", str(origin), str(repo)], check=True)
        return repo

    def test_a_dirty_holder_is_not_borrowed(self, tmp_path):
        repo = self._repo(tmp_path)
        holder = tmp_path / "agent_wt"
        subprocess.run(["git", "-C", str(repo), "worktree", "add", "-q", str(holder), "fix/thing"],
                       check=True)
        (holder / "a.py").write_text("agent edit\n")
        config = {"_state_dir": tmp_path / "state"}

        with patch("features.own_prs.get_repos", return_value=[{"name": "svc", "path": repo}]):
            wt = own_prs._ensure_worktree(config, make_pr(repo="svc", branch="fix/thing"))

        assert wt is not None
        assert wt.resolve() != holder.resolve()
        assert git_util.run_git(wt, ["status", "--porcelain"]).stdout == ""
        assert (holder / "a.py").read_text() == "agent edit\n"

    def test_reuse_drops_leftovers_of_an_earlier_run(self, tmp_path):
        repo = self._repo(tmp_path)
        config = {"_state_dir": tmp_path / "state"}
        pr = make_pr(repo="svc", branch="fix/thing")

        with patch("features.own_prs.get_repos", return_value=[{"name": "svc", "path": repo}]):
            wt = own_prs._ensure_worktree(config, pr)
            (wt / "a.py").write_text("half a fix\n")
            (wt / "run_tests.sh").write_text("echo\n")
            again = own_prs._ensure_worktree(config, pr)

        assert again == wt
        assert git_util.run_git(wt, ["status", "--porcelain"]).stdout == ""


def _ago(days):
    return (datetime.now(timezone.utc) - timedelta(days=days)).isoformat()


class TestOneRemoteListingPerRepository:
    """The poll asked origin once per PR branch, and each call could wait 30 s
    on a slow remote. One listing per repository must answer every PR."""

    def _config(self, tmp_path):
        return {"_state_dir": tmp_path, "_base_url": "http://base",
                "job": {"key": "test", "platform": "github"},
                "features": {"review_prs": True},
                "pr": {"auto_update_branch": True},
                "workspace": {"repos": [], "base_branch": "main"}}

    def _run(self, tmp_path, prs, repos):
        platform = MagicMock()
        platform.list_my_open_prs.return_value = prs
        pr_state = {}
        remote_calls = []

        def fake_run(cmd, **kw):
            remote_calls.append((cmd, kw.get("cwd")))
            out = "".join(f"sha-{kw['cwd']}-{b}\trefs/heads/{b}\n" for b in ("main", "fix/a", "fix/b"))
            return MagicMock(returncode=0, stdout=out, stderr="")

        with patch("features.own_prs.make_platform", return_value=platform), \
             patch("features.own_prs.state.load", side_effect=lambda m: pr_state if m == "own_prs" else {}), \
             patch("features.own_prs.state.save"), \
             patch("features.own_prs.get_repos", return_value=repos), \
             patch("features.own_prs._cache_pr_metadata"), \
             patch("features.own_prs._check_comments"), \
             patch("features.own_prs._check_ci"), \
             patch("features.own_prs._check_stale"), \
             patch("features.own_prs._ensure_worktree", return_value=None), \
             patch("core.branch_sync.subprocess.run", side_effect=fake_run):
            own_prs.check(self._config(tmp_path))
        return remote_calls, pr_state

    def test_n_prs_of_one_repository_share_one_ls_remote(self, tmp_path):
        prs = [make_pr(repo="svc", id=i, branch="fix/a", updated_on=_ago(1)) for i in range(1, 6)]
        calls, pr_state = self._run(tmp_path, prs, [{"name": "svc", "path": "/repo/svc"}])
        assert [c for c, _ in calls] == [["git", "ls-remote", "--heads", "origin"]]
        assert {pr_state[f"svc/{i}"]["base_sync_sha"] for i in range(1, 6)} == {"sha-/repo/svc-main"}

    def test_each_repository_is_listed_once(self, tmp_path):
        prs = ([make_pr(repo="svc", id=i, updated_on=_ago(1)) for i in range(1, 4)]
               + [make_pr(repo="web", id=i, updated_on=_ago(1)) for i in range(1, 3)])
        repos = [{"name": "svc", "path": "/repo/svc"}, {"name": "web", "path": "/repo/web"}]
        calls, pr_state = self._run(tmp_path, prs, repos)
        assert sorted(cwd for _, cwd in calls) == ["/repo/svc", "/repo/web"]
        assert pr_state["web/2"]["base_sync_sha"] == "sha-/repo/web-main"


class TestInactivePrsSkipTheExpensiveWork:
    def _run(self, tmp_path, prs):
        platform = MagicMock()
        platform.list_my_open_prs.return_value = prs
        config = {"_state_dir": tmp_path, "_base_url": "http://base",
                  "job": {"key": "test", "platform": "github"},
                  "features": {"review_prs": True}, "workspace": {"repos": []}}
        mocks = {}
        with patch("features.own_prs.make_platform", return_value=platform), \
             patch("features.own_prs.state.load", return_value={}), \
             patch("features.own_prs.state.save") as mocks["save"], \
             patch("features.own_prs._cache_pr_metadata") as mocks["meta"], \
             patch("features.own_prs._check_comments") as mocks["comments"], \
             patch("features.own_prs._check_base_fresh") as mocks["base"], \
             patch("features.own_prs._check_ci") as mocks["ci"], \
             patch("features.own_prs._check_stale") as mocks["stale"]:
            own_prs.check(config)
        return mocks

    def test_a_pr_untouched_past_the_cutoff_keeps_only_its_digest_data(self, tmp_path):
        old = make_pr(id=1, updated_on=_ago(own_prs.INACTIVE_PR_DAYS + 1))
        fresh = make_pr(id=2, updated_on=_ago(own_prs.INACTIVE_PR_DAYS - 1))
        mocks = self._run(tmp_path, [old, fresh])
        assert [c.args[3]["id"] for c in mocks["comments"].call_args_list] == [2]
        for name in ("base", "ci"):
            assert [c.args[2]["id"] for c in mocks[name].call_args_list] == [2]
        assert [c.args[1]["id"] for c in mocks["meta"].call_args_list] == [1, 2]
        assert [c.args[0]["id"] for c in mocks["stale"].call_args_list] == [1, 2]
        assert set(mocks["save"].call_args.args[1]) == {"myrepo/1", "myrepo/2"}

    def test_a_pr_without_updated_on_is_treated_as_active(self, tmp_path):
        pr = make_pr(id=3)
        pr.pop("updated_on")
        mocks = self._run(tmp_path, [pr])
        mocks["comments"].assert_called_once()
        mocks["base"].assert_called_once()
        mocks["ci"].assert_called_once()


class TestEnsureWorktreeFetchesOnlyOnChange:
    def _fetches(self, config, pr, heads_cache):
        real_run = subprocess.run
        fetches = []

        def spy(cmd, *a, **kw):
            if cmd[:2] == ["git", "fetch"]:
                fetches.append(cmd)
            return real_run(cmd, *a, **kw)

        with patch("features.own_prs.subprocess.run", side_effect=spy):
            wt = own_prs._ensure_worktree(config, pr, heads_cache=heads_cache)
        return wt, fetches

    def test_unchanged_branch_is_not_fetched_and_a_moved_one_is(self, tmp_path):
        repo = TestPrWorktreeIsOwned()._repo(tmp_path)
        config = {"_state_dir": tmp_path / "state"}
        pr = make_pr(repo="svc", branch="fix/thing")
        with patch("features.own_prs.get_repos", return_value=[{"name": "svc", "path": repo}]):
            own_prs._ensure_worktree(config, pr)
            wt, fetches = self._fetches(config, pr, {})
            assert fetches == []

            seed = tmp_path / "seed"
            subprocess.run(["git", "-C", str(seed), "checkout", "-q", "fix/thing"], check=True)
            subprocess.run(["git", "-C", str(seed), "-c", "user.email=t@t", "-c", "user.name=t",
                            "commit", "-q", "--allow-empty", "-m", "moved"], check=True)
            subprocess.run(["git", "-C", str(seed), "push", "-q", str(tmp_path / "origin.git"),
                            "fix/thing"], check=True)
            moved = git_util.run_git(seed, ["rev-parse", "HEAD"]).stdout.strip()
            wt, fetches = self._fetches(config, pr, {})

        assert fetches == [["git", "fetch", "origin", "fix/thing"]]
        assert git_util.head_sha(wt) == moved
        assert branch_sync.remote_heads(repo)["fix/thing"] == moved
