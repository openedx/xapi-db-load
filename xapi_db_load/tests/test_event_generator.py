"""
Validation tests for ``EventGenerator._validate_config`` and basic setup.
"""

import asyncio
import datetime
import json
import logging
import re
import statistics
from types import SimpleNamespace

import pytest

from xapi_db_load.constants import (
    COMPETENCY_CRITERION_OVERRIDE_VALUES,
    COMPETENCY_MASTERY_MEDIAN_DAYS_RANGE,
    COMPETENCY_RULE_PROFILE_PAYLOAD,
    COMPETENCY_SUBSECTION_TAGS_RANGE,
    DEFAULT_FIRST_CATALOG_PATHWAY_ID,
    DEFAULT_FIRST_COMPETENCY_CRITERIA_GROUP_ID,
    DEFAULT_FIRST_COMPETENCY_CRITERION_ID,
    DEFAULT_FIRST_COMPETENCY_RULE_PROFILE_ID,
    DEFAULT_FIRST_COURSE_ENROLLMENT_ID,
    DEFAULT_FIRST_PATHWAY_ENROLLMENT_ID,
    DEFAULT_FIRST_STUDENT_COMPETENCY_COURSE_STATUS_ID,
    DEFAULT_FIRST_STUDENT_COMPETENCY_CRITERION_STATUS_ID,
    DEFAULT_FIRST_STUDENT_COMPETENCY_STATUS_ID,
    DEFAULT_NUM_CATALOG_PATHWAYS,
    DEFAULT_NUM_ENROLLMENTS_PER_PATHWAY,
    ENROLLMENT_MODES,
    OBJECT_TAGS_PER_BLOCK_RANGE,
    PATHWAY_CATEGORIES,
)
from xapi_db_load.course_configs import Actor
from xapi_db_load.generate_load_async import (
    SUBSECTION_BLOCK_MARKER,
    EventGenerator,
    StudentCompetencyCourseStatusRow,
    StudentCompetencyStatusRow,
    _as_utc_datetime,
    to_sink_datetime,
)


def _base_config(**overrides) -> dict:
    """Return a valid config dict that can be tweaked per-test via overrides."""
    base = {
        "lms_url": "http://localhost:18000",
        "start_date": datetime.date(2023, 1, 1),
        "end_date": datetime.date(2023, 6, 1),
        "course_length_days": 30,
        "num_organizations": 1,
        "num_actors": 5,
        "num_course_sizes": {"small": 1},
        "num_course_publishes": 1,
        "course_size_makeup": {
            "small": {
                "actors": 2,
                "problems": 1,
                "videos": 1,
                "chapters": 1,
                "sequences": 1,
                "verticals": 1,
                "forum_posts": 1,
            }
        },
        "batch_size": 1,
        "num_xapi_batches": 1,
        "num_actor_profile_changes": 1,
    }
    base.update(overrides)
    return base


def _make_generator(config: dict) -> EventGenerator:
    return EventGenerator(config, logging.getLogger("test"), None)


def test_valid_config_does_not_raise():
    """A correctly-formed config produces an EventGenerator without error."""
    _make_generator(_base_config())


@pytest.mark.parametrize(
    "overrides,expected_substring",
    [
        pytest.param(
            {
                "start_date": datetime.date(2023, 6, 1),
                "end_date": datetime.date(2023, 1, 1),
            },
            "Start date must be before end date",
            id="start_after_end",
        ),
        pytest.param(
            {
                "start_date": datetime.date(2023, 1, 1),
                "end_date": datetime.date(2023, 1, 1),
            },
            "Start date must be before end date",
            id="start_equals_end",
        ),
        pytest.param(
            {
                "start_date": datetime.date(2023, 1, 1),
                "end_date": datetime.date(2023, 1, 15),
                "course_length_days": 30,
            },
            "longer than course_length_days",
            id="window_shorter_than_course",
        ),
        pytest.param(
            {
                "num_actors": 2,
                "course_size_makeup": {
                    "small": {
                        "actors": 5,
                        "problems": 1,
                        "videos": 1,
                        "chapters": 1,
                        "sequences": 1,
                        "verticals": 1,
                        "forum_posts": 1,
                    }
                },
            },
            "wants more actors",
            id="actors_exceed_num_actors",
        ),
        pytest.param({"first_tag_id": 0}, "first_tag_id must be a positive integer", id="tag_id_zero"),
        pytest.param(
            {"first_taxonomy_id": "1000"},
            "first_taxonomy_id must be a positive integer",
            id="taxonomy_id_string",
        ),
        pytest.param(
            {"first_student_competency_course_status_id": True},
            "first_student_competency_course_status_id must be a positive integer",
            id="course_status_id_bool",
        ),
        pytest.param(
            {"first_course_enrollment_id": 0},
            "first_course_enrollment_id must be a positive integer",
            id="course_enrollment_id_zero",
        ),
        pytest.param(
            {"taxonomy_type": "competencies"},
            "taxonomy_type must be one of tags, competency",
            id="taxonomy_type_misspelled",
        ),
        pytest.param({"org_prefix": "Org'"}, "org_prefix must be letters and digits", id="org_prefix_quote"),
        pytest.param(
            {"taxonomy_export_id": "it's"},
            "taxonomy_export_id must be a string without quotes",
            id="export_id_quote",
        ),
    ],
)
def test_invalid_config_raises(overrides, expected_substring):
    """Each invalid config combination raises ``ValueError`` with a helpful message."""
    with pytest.raises(ValueError, match=expected_substring):
        _make_generator(_base_config(**overrides))


def test_instances_have_isolated_state():
    """Two generators must not share ``actors``/``courses``/``orgs`` collections."""
    a = _make_generator(_base_config())
    b = _make_generator(_base_config())

    a.actors.append("sentinel")  # type: ignore[arg-type]
    a.orgs.append("sentinel")

    assert not b.actors
    assert not b.orgs


def test_catalog_pathways_defaults():
    """
    Without pathway settings the default number of pathways is created, starting
    at the default id, and every category is used.
    """
    gen = _make_generator(_base_config(num_organizations=3))
    gen.setup_orgs()
    gen.setup_catalog_pathways()
    pathways = gen.catalog_pathways

    assert len(pathways) == DEFAULT_NUM_CATALOG_PATHWAYS
    assert pathways[0]["id"] == DEFAULT_FIRST_CATALOG_PATHWAY_ID
    assert {p["category_code"] for p in pathways} == {
        code for code, _ in PATHWAY_CATEGORIES
    }


def test_catalog_pathways_first_id():
    """first_catalog_pathway_id moves the id range."""
    gen = _make_generator(
        _base_config(num_catalog_pathways=2, first_catalog_pathway_id=500)
    )
    gen.setup_orgs()
    gen.setup_catalog_pathways()

    assert [p["id"] for p in gen.catalog_pathways] == [500, 501]


@pytest.mark.parametrize("num_orgs", [1, 2, 3, 5])
def test_catalog_pathways_spread_across_orgs_and_categories(num_orgs):
    """
    Pathways rotate through every org, every org gets every category once it has
    as many pathways as there are categories, and ids and codes are unique.
    """
    num_categories = len(PATHWAY_CATEGORIES)
    num_pathways = num_orgs * num_categories
    gen = _make_generator(
        _base_config(num_organizations=num_orgs, num_catalog_pathways=num_pathways)
    )
    gen.setup_orgs()
    gen.setup_catalog_pathways()
    pathways = gen.catalog_pathways

    assert len(pathways) == num_pathways
    assert {p["org"] for p in pathways} == set(gen.orgs)
    assert len({p["id"] for p in pathways}) == num_pathways
    assert len({(p["org"], p["pathway_code"]) for p in pathways}) == num_pathways
    for org in gen.orgs:
        org_categories = {p["category_code"] for p in pathways if p["org"] == org}
        assert len(org_categories) == num_categories
    for p in pathways:
        created = datetime.datetime.fromisoformat(p["created"])
        modified = datetime.datetime.fromisoformat(p["modified"])
        assert created <= modified
        assert gen.start_date <= created.date()
        assert modified.date() <= gen.end_date


def test_catalog_pathways_can_be_disabled():
    """num_catalog_pathways: 0 creates no pathways."""
    gen = _make_generator(_base_config(num_catalog_pathways=0))
    gen.setup_orgs()
    gen.setup_catalog_pathways()

    assert not gen.catalog_pathways


# The format DRF's DateTimeField writes, which the platform-plugin-aspects
# sinks send to ClickHouse, e.g. 2026-10-29T21:18:23.286693Z.
SINK_DATETIME_RE = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d{6})?Z$")


@pytest.mark.parametrize(
    "value,expected",
    [
        (
            datetime.datetime(2026, 10, 29, 21, 18, 23, 286693, tzinfo=datetime.UTC),
            "2026-10-29T21:18:23.286693Z",
        ),
        # DRF drops zero microseconds, because isoformat() does.
        (
            datetime.datetime(2026, 1, 1, 12, 34, 56, tzinfo=datetime.UTC),
            "2026-01-01T12:34:56Z",
        ),
        # Other offsets are converted to UTC first.
        (
            datetime.datetime(
                2026,
                1,
                1,
                7,
                34,
                56,
                tzinfo=datetime.timezone(datetime.timedelta(hours=-5)),
            ),
            "2026-01-01T12:34:56Z",
        ),
    ],
)
def test_to_sink_datetime(value, expected):
    """Datetimes are formatted the way the LMS sinks write them."""
    assert to_sink_datetime(value) == expected


def test_catalog_pathways_use_sink_datetime_format():
    """created and modified are strings in the format the LMS sink writes."""
    gen = _make_generator(_base_config())
    gen.setup_orgs()
    gen.setup_catalog_pathways()

    for p in gen.catalog_pathways:
        assert SINK_DATETIME_RE.match(p["created"]), p["created"]
        assert SINK_DATETIME_RE.match(p["modified"]), p["modified"]


async def _make_enrolled_generator(**overrides) -> EventGenerator:
    """Run the whole setup, which ends by enrolling learners in the pathways."""
    gen = _make_generator(_base_config(**overrides))
    await gen.run_task()
    return gen


def test_pathway_enrollments_defaults():
    """
    Each pathway gets the default number of distinct learners, ids count up
    from the default first id, and every actor_id is a known actor's xAPI id.
    """
    gen = asyncio.run(_make_enrolled_generator(num_organizations=3))
    enrollments = gen.pathway_enrollments
    per_pathway = min(DEFAULT_NUM_ENROLLMENTS_PER_PATHWAY, len(gen.actors))

    assert len(enrollments) == DEFAULT_NUM_CATALOG_PATHWAYS * per_pathway
    assert [e["id"] for e in enrollments] == list(
        range(
            DEFAULT_FIRST_PATHWAY_ENROLLMENT_ID,
            DEFAULT_FIRST_PATHWAY_ENROLLMENT_ID + len(enrollments),
        )
    )
    actor_ids = {a.id for a in gen.actors}
    pathways = {p["id"]: p for p in gen.catalog_pathways}
    for pathway_id in pathways:
        learners = [
            e["actor_id"] for e in enrollments if e["catalog_pathway_id"] == pathway_id
        ]
        assert len(learners) == len(set(learners)) == per_pathway
        assert set(learners) <= actor_ids

    for e in enrollments:
        assert SINK_DATETIME_RE.match(e["created"]), e["created"]
        assert SINK_DATETIME_RE.match(e["modified"]), e["modified"]
        created = datetime.datetime.fromisoformat(e["created"])
        modified = datetime.datetime.fromisoformat(e["modified"])
        pathway_created = datetime.datetime.fromisoformat(
            pathways[e["catalog_pathway_id"]]["created"]
        )
        assert pathway_created <= created <= modified
        assert modified.date() <= gen.end_date
        if e["is_active"]:
            assert created == modified


def test_course_enrollments_one_per_learner_and_course_run():
    """
    Every learner a course enrolled gets one row, created at their enrollment
    time, with their xAPI id and no username or user id; ids count up from the
    default first id.
    """
    gen = asyncio.run(
        _make_enrolled_generator(num_course_sizes={"small": 4}, num_actors=5)
    )
    enrollments = list(gen.get_course_enrollments())
    expected = {
        (course.course_id, enrolled.actor.id): enrolled.enroll_datetime
        for course in gen.courses
        for enrolled in course.unique_enrollments()
    }

    assert len(enrollments) == len(expected)
    assert [e["id"] for e in enrollments] == list(
        range(
            DEFAULT_FIRST_COURSE_ENROLLMENT_ID,
            DEFAULT_FIRST_COURSE_ENROLLMENT_ID + len(enrollments),
        )
    )
    for e in enrollments:
        assert set(e) == {"id", "course_key", "created", "is_active", "mode", "actor_id"}
        assert SINK_DATETIME_RE.match(e["created"]), e["created"]
        enrolled_at = expected[(e["course_key"], e["actor_id"])]
        assert datetime.datetime.fromisoformat(e["created"]) == _as_utc_datetime(
            enrolled_at
        )
        assert e["mode"] in ENROLLMENT_MODES
        assert isinstance(e["is_active"], bool)


def test_course_enrollments_first_id_and_inactive():
    """first_course_enrollment_id moves the ids, and some learners unenroll."""
    gen = asyncio.run(
        _make_enrolled_generator(
            num_actors=50,
            num_course_sizes={"small": 10},
            course_size_makeup={
                "small": {
                    "actors": 50,
                    "problems": 1,
                    "videos": 1,
                    "chapters": 1,
                    "sequences": 1,
                    "verticals": 1,
                    "forum_posts": 1,
                }
            },
            first_course_enrollment_id=7,
        )
    )
    enrollments = list(gen.get_course_enrollments())

    assert enrollments[0]["id"] == 7
    # 500 enrollments at a 10% unenroll ratio; both kinds are all but certain.
    assert {e["is_active"] for e in enrollments} == {True, False}


def test_course_enrollments_match_the_competency_statuses():
    """
    A learner enrolled twice in a course (actors are drawn with replacement)
    gets one enrollment row, and every competency course status belongs to an
    enrolled learner and comes after their enrollment.
    """
    gen = _competency_generator()
    assert any(
        len(course.unique_enrollments()) < len(course.actors) for course in gen.courses
    ), "the fixture should enroll some learner twice"

    enrolled_at = {}
    for e in gen.get_course_enrollments():
        key = (e["course_key"], e["actor_id"])
        assert key not in enrolled_at, f"{key} is enrolled twice"
        enrolled_at[key] = datetime.datetime.fromisoformat(e["created"])

    assert gen.student_competency_course_statuses
    for s in gen.student_competency_course_statuses:
        key = (s["course_key"], s["actor_id"])
        assert key in enrolled_at, f"{key} has a status but no enrollment"
        assert enrolled_at[key] <= datetime.datetime.fromisoformat(s["created"])


def test_course_enrollments_can_be_turned_off():
    """write_course_enrollments: false writes none, for installs before 0046."""
    gen = asyncio.run(_make_enrolled_generator(write_course_enrollments=False))

    assert not gen.writes_course_enrollments
    assert gen.get_course_enrollment_count() == 0
    assert not list(gen.get_course_enrollments())


def test_course_enrollments_are_the_same_on_every_read():
    """
    The rows are drawn anew on each read, from a seed fixed at setup, so two
    backends reading them get the same is_active and mode draws, and the
    count matches the rows.
    """
    gen = asyncio.run(_make_enrolled_generator(num_actors=50))

    first = list(gen.get_course_enrollments())
    assert first == list(gen.get_course_enrollments())
    assert gen.get_course_enrollment_count() == len(first)


def test_course_enrollments_come_before_the_enrollment_events():
    """
    A learner drawn twice for a course keeps their earliest enrollment, so
    none of their enrollment events comes before their row's created.
    """
    gen = _competency_generator()
    assert any(
        len(course.unique_enrollments()) < len(course.actors) for course in gen.courses
    ), "the fixture should enroll some learner twice"
    created = {
        (e["course_key"], e["actor_id"]): datetime.datetime.fromisoformat(e["created"])
        for e in gen.get_course_enrollments()
    }
    course_keys = {course.course_url: course.course_id for course in gen.courses}

    for event in gen.get_enrollment_events():
        key = (course_keys[event["course_run_id"]], event["actor_id"])
        assert _as_utc_datetime(event["emission_time"]) >= created[key], key


def test_pathway_enrollments_prefer_learners_of_the_pathway_org():
    """
    Learners come from the pathway org's courses first, so their xAPI activity
    is in the same org.
    """
    gen = asyncio.run(
        _make_enrolled_generator(
            num_organizations=1,
            num_actors=5,
            num_catalog_pathways=1,
            # Courses pick their actors with replacement, so only one distinct
            # course learner is guaranteed.
            num_enrollments_per_pathway=1,
        )
    )
    course_learners = {ea.actor.id for c in gen.courses for ea in c.actors}

    assert len(gen.pathway_enrollments) == 1
    assert gen.pathway_enrollments[0]["actor_id"] in course_learners


def test_pathway_enrollments_capped_at_num_actors():
    """A pathway can't have more distinct learners than there are actors."""
    gen = asyncio.run(
        _make_enrolled_generator(
            num_actors=3, num_catalog_pathways=2, num_enrollments_per_pathway=10
        )
    )

    assert len(gen.pathway_enrollments) == 2 * 3


def test_pathway_enrollments_first_id_and_inactive():
    """first_pathway_enrollment_id moves the ids, and some learners unenroll."""
    gen = asyncio.run(
        _make_enrolled_generator(
            num_actors=50,
            num_catalog_pathways=10,
            num_enrollments_per_pathway=50,
            first_pathway_enrollment_id=7,
        )
    )
    enrollments = gen.pathway_enrollments

    assert enrollments[0]["id"] == 7
    # 500 enrollments at a 10% unenroll ratio; both kinds are all but certain.
    assert {e["is_active"] for e in enrollments} == {True, False}


def test_pathway_enrollments_none_without_pathways():
    """num_catalog_pathways: 0 also means no enrollments."""
    gen = asyncio.run(_make_enrolled_generator(num_catalog_pathways=0))

    assert not gen.pathway_enrollments


def _competency_generator(**overrides) -> EventGenerator:
    """A whole setup whose fake taxonomy is a competency taxonomy, with enough learners."""
    config = {
        "taxonomy_type": "competency",
        "taxonomy_export_id": "music",
        "num_actors": 40,
        "num_course_sizes": {"small": 3},
        "course_size_makeup": {
            "small": {
                "actors": 30,
                "problems": 10,
                "videos": 5,
                "chapters": 2,
                "sequences": 6,
                "verticals": 8,
                "forum_posts": 1,
            }
        },
    }
    config.update(overrides)
    return asyncio.run(_make_enrolled_generator(**config))


def test_org_prefix():
    """org_prefix names the fake organizations, so a load can be told apart in the org filters."""
    gen = _make_generator(_base_config(num_organizations=2, org_prefix="Competency"))
    gen.setup_orgs()

    assert gen.orgs == ["Competency0", "Competency1"]


def test_first_taxonomy_tag_and_object_tag_ids():
    """
    The first_* ids move the fake taxonomy, tag and object tag ids, tag ids are
    unique across taxonomies, and object tag ids count up across courses.
    """
    gen = _competency_generator(first_taxonomy_id=500, first_tag_id=1000, first_object_tag_id=7000)

    assert list(gen.taxonomy_ids.values()) == [500]
    assert [t["tag_id"] for t in gen.tags] == list(range(1000, 1000 + len(gen.tags)))
    object_tag_ids = [
        o["object_tag_id"]
        for c in gen.courses
        for o in c.get_object_tags()
    ]
    assert object_tag_ids == list(range(7000, 7000 + len(object_tag_ids)))
    assert {
        o["export_id"]
        for c in gen.courses
        for o in c.get_object_tags()
    } == {"music"}


def test_object_tags_are_stable():
    """Every call returns the same object tags, so all backends write the same rows."""
    gen = _competency_generator()
    course = gen.courses[0]

    assert course.get_object_tags() is course.get_object_tags()


def test_no_competency_statuses_without_a_competency_taxonomy():
    """A "tags" taxonomy isn't a competency taxonomy, so no statuses are generated."""
    gen = _competency_generator(taxonomy_type="tags")

    assert gen.taxonomy_type == "tags"
    assert not gen.student_competency_statuses
    assert not gen.student_competency_course_statuses
    assert not gen.competency_criteria
    assert not gen.student_competency_criterion_statuses


def test_taxonomy_type_defaults_to_tags():
    """Without taxonomy_type in the config, the fake taxonomy is a plain "tags" one."""
    assert "taxonomy_type" not in _base_config()
    assert _make_generator(_base_config()).taxonomy_type == "tags"


def test_competency_statuses_follow_core_rules():
    """
    One row per learner and competency, only PartiallyAttempted or Demonstrated,
    created before modified, a Partially row unchanged since created, ids from the
    default first id, and every learner a known actor.
    """
    gen = _competency_generator()
    statuses = gen.student_competency_statuses
    actor_ids = {a.id for a in gen.actors}

    assert statuses
    assert [s["id"] for s in statuses] == list(
        range(
            DEFAULT_FIRST_STUDENT_COMPETENCY_STATUS_ID,
            DEFAULT_FIRST_STUDENT_COMPETENCY_STATUS_ID + len(statuses),
        )
    )
    assert len({(s["actor_id"], s["tag_id"]) for s in statuses}) == len(statuses)
    assert {(s["status_id"], s["status_name"]) for s in statuses} == {
        (20, "PartiallyAttempted"),
        (30, "Demonstrated"),
    }
    for s in statuses:
        assert s["actor_id"] in actor_ids
        assert SINK_DATETIME_RE.match(s["created"]), s["created"]
        assert SINK_DATETIME_RE.match(s["modified"]), s["modified"]
        created = datetime.datetime.fromisoformat(s["created"])
        modified = datetime.datetime.fromisoformat(s["modified"])
        assert created <= modified
        assert modified.date() <= gen.end_date
        if s["status_id"] == 20:
            assert created == modified


def test_competency_statuses_only_for_assessed_competencies_and_their_parents():
    """
    A learner's statuses cover competencies with criteria in their courses, plus
    ancestors. A parent is Demonstrated once every child the learner has a status
    on is, and, unless it has criteria itself, only then.
    """
    gen = _competency_generator()
    tags = {t["tag_id"]: t for t in gen.tags}
    assessed_by_actor: dict = {}
    for course in gen.courses:
        tagged = {
            c["tag_id"] for c in gen.competency_criteria if c["course_key"] == course.course_id
        }
        for enrolled in course.actors:
            assessed_by_actor.setdefault(enrolled.actor.id, set()).update(tagged)

    def ancestors(tag_id):
        parent = tags[tag_id]["parent_int_id"]
        return set() if parent is None else {parent} | ancestors(parent)

    by_actor: dict = {}
    for s in gen.student_competency_statuses:
        by_actor.setdefault(s["actor_id"], {})[s["tag_id"]] = s
    for actor_id, rows in by_actor.items():
        allowed = set(assessed_by_actor[actor_id])
        for tag_id in assessed_by_actor[actor_id]:
            allowed |= ancestors(tag_id)
        assert set(rows) <= allowed
        for tag_id, row in rows.items():
            children = [r for t, r in rows.items() if tags[t]["parent_int_id"] == tag_id]
            if not children:
                continue
            all_done = all(c["status_id"] == 30 for c in children)
            if tag_id in assessed_by_actor[actor_id]:
                # Has criteria too: rolling up only ever raises it.
                if all_done:
                    assert row["status_id"] == 30
            else:
                assert (row["status_id"] == 30) == all_done


def test_competency_statuses_spread_time_to_mastery():
    """
    Competencies differ in difficulty, from hours to weeks, so their time-to-mastery
    boxes sit at different heights; within one competency learners still vary.
    """
    gen = _competency_generator(num_actors=200, course_size_makeup={
        "small": {
            "actors": 150, "problems": 10, "videos": 5, "chapters": 2,
            "sequences": 6, "verticals": 8, "forum_posts": 1,
        }
    })
    medians = gen.competency_mastery_median_days
    low, high = COMPETENCY_MASTERY_MEDIAN_DAYS_RANGE
    assert all(low <= m <= high for m in medians.values())
    assert max(medians.values()) / min(medians.values()) > 10

    tags = {t["tag_id"]: t for t in gen.tags}
    leaves = {t for t in tags if not any(o["parent_int_id"] == t for o in tags.values())}
    by_tag: dict = {}
    for s in gen.student_competency_statuses:
        if s["status_id"] == 30 and s["tag_id"] in leaves:
            days = (
                datetime.datetime.fromisoformat(s["modified"])
                - datetime.datetime.fromisoformat(s["created"])
            ).total_seconds() / 86400
            by_tag.setdefault(s["tag_id"], []).append(days)

    observed = {t: statistics.median(d) for t, d in by_tag.items() if len(d) >= 20}
    assert len(observed) >= 3
    fastest, slowest = min(observed, key=observed.get), max(observed, key=observed.get)
    assert observed[slowest] > 5 * observed[fastest]
    assert medians[slowest] > medians[fastest]
    for days in by_tag.values():
        if len(days) >= 20:
            assert max(days) > 1.5 * min(days)


def test_first_competency_status_lands_soon_after_enrollment():
    """
    A learner's first status in a course comes soon after they enroll in that
    course, not anywhere in the course.

    A competency gets statuses only in the courses where it has criteria, so
    each course status is measured against the enrollment in its own course:
    the one the generator kept (``RandomCourse.unique_enrollments``).
    """
    gen = _competency_generator()
    enrolled = {}
    for course in gen.courses:
        for e in course.unique_enrollments():
            when = e.enroll_datetime
            if not isinstance(when, datetime.datetime):
                when = datetime.datetime.combine(when, datetime.time(), tzinfo=datetime.UTC)
            enrolled[(e.actor.id, course.course_id)] = when
    gaps = [
        (
            datetime.datetime.fromisoformat(s["created"])
            - enrolled[(s["actor_id"], s["course_key"])]
        ).total_seconds()
        / 3600
        for s in gen.student_competency_course_statuses
    ]
    assert min(gaps) >= 0
    assert statistics.median(gaps) < 48


def test_course_statuses_include_attempted_not_demonstrated():
    """
    Course-level group statuses use all three stored values, including the
    AttemptedNotDemonstrated that the competency level never holds, one row per
    learner, competency and course, with ids from the default first id.
    """
    gen = _competency_generator()
    rows = gen.student_competency_course_statuses

    assert rows
    assert {r["status_id"] for r in rows} == {10, 20, 30}
    assert [r["id"] for r in rows] == list(
        range(
            DEFAULT_FIRST_STUDENT_COMPETENCY_COURSE_STATUS_ID,
            DEFAULT_FIRST_STUDENT_COMPETENCY_COURSE_STATUS_ID + len(rows),
        )
    )
    assert len({(r["actor_id"], r["tag_id"], r["course_key"]) for r in rows}) == len(rows)
    course_keys = {c.course_id for c in gen.courses}
    assert {r["course_key"] for r in rows} <= course_keys
    # One course group per competency and course; no group tree columns.
    groups = {(r["tag_id"], r["course_key"]): r["group_id"] for r in rows}
    assert len(set(groups.values())) == len(groups)
    assert not {"parent_group_id", "group_level"} & set(rows[0])


def test_competency_status_agrees_with_course_statuses():
    """
    A leaf competency's row is Demonstrated exactly when some course group is,
    and otherwise PartiallyAttempted, including when every course is
    AttemptedNotDemonstrated, as core's rollup records it. A parent's row is at
    least that, as its children may raise it.
    """
    gen = _competency_generator()
    by_pair: dict = {}
    for r in gen.student_competency_course_statuses:
        by_pair.setdefault((r["actor_id"], r["tag_id"]), []).append(r["status_id"])
    competency = {(s["actor_id"], s["tag_id"]): s["status_id"] for s in gen.student_competency_statuses}

    parents = {t["parent_int_id"] for t in gen.tags}

    assert by_pair
    for (actor_id, tag_id), course_statuses in by_pair.items():
        from_courses = 30 if 30 in course_statuses else 20
        if tag_id in parents:
            # Its children can raise it further, never lower it.
            assert competency[(actor_id, tag_id)] >= from_courses
        else:
            assert competency[(actor_id, tag_id)] == from_courses


def test_as_utc_datetime():
    """Plain dates and naive datetimes become UTC datetimes; aware ones are kept."""
    utc = datetime.timezone.utc
    assert _as_utc_datetime(datetime.date(2024, 1, 2)) == datetime.datetime(2024, 1, 2, tzinfo=utc)
    assert _as_utc_datetime(datetime.datetime(2024, 1, 2, 3)) == datetime.datetime(2024, 1, 2, 3, tzinfo=utc)
    aware = datetime.datetime(2024, 1, 2, 3, tzinfo=datetime.timezone(datetime.timedelta(hours=-5)))
    assert _as_utc_datetime(aware) is aware


def _status(actor, status_id, created_day, modified_day=None):
    """A competency-level row created and modified on days of January 2023."""
    def day(d):
        return datetime.datetime(2023, 1, d, tzinfo=datetime.UTC)
    return StudentCompetencyStatusRow(
        actor, status_id, day(created_day), day(modified_day or created_day)
    )


def _tags(parents: dict) -> dict:
    """tags_by_id from tag_id -> parent tag id."""
    return {t: {"tag_id": t, "parent_int_id": p} for t, p in parents.items()}


def _actor():
    return Actor(1)


def test_roll_up_raises_a_parent_with_its_own_status():
    """
    A parent tagged on a block has its own status; once every child is
    Demonstrated, rolling up raises it to Demonstrated instead of skipping it.
    """
    actor = _actor()
    statuses = {
        (1, 1): _status(actor, 20, 2),
        (1, 2): _status(actor, 30, 3, 9),
    }
    EventGenerator.roll_up_statuses(statuses, _tags({1: None, 2: 1}))

    parent = statuses[(1, 1)]
    assert parent.status_id == 30
    assert parent.created == datetime.datetime(2023, 1, 2, tzinfo=datetime.UTC)
    assert parent.modified == datetime.datetime(2023, 1, 9, tzinfo=datetime.UTC)


def test_roll_up_never_lowers_a_parent():
    """A Demonstrated parent stays Demonstrated when a child is only PartiallyAttempted."""
    actor = _actor()
    statuses = {
        (1, 1): _status(actor, 30, 2, 4),
        (1, 2): _status(actor, 20, 1),
    }
    EventGenerator.roll_up_statuses(statuses, _tags({1: None, 2: 1}))

    parent = statuses[(1, 1)]
    assert parent.status_id == 30
    assert parent.modified == datetime.datetime(2023, 1, 4, tzinfo=datetime.UTC)


def test_roll_up_walks_every_level():
    """Grandparents are computed from parents that were themselves rolled up."""
    actor = _actor()
    statuses = {
        (1, 3): _status(actor, 30, 1, 5),
        (1, 4): _status(actor, 30, 2, 6),
    }
    EventGenerator.roll_up_statuses(statuses, _tags({1: None, 2: 1, 3: 2, 4: 2}))

    assert statuses[(1, 2)].status_id == 30
    assert statuses[(1, 1)].status_id == 30
    assert statuses[(1, 1)].modified == datetime.datetime(2023, 1, 6, tzinfo=datetime.UTC)


def test_roll_up_handles_a_root_tag_with_id_zero():
    """A parent id of 0 is still a parent: only None means a root tag."""
    actor = _actor()
    statuses = {(1, 1): _status(actor, 30, 1, 3)}
    EventGenerator.roll_up_statuses(statuses, _tags({0: None, 1: 0}))

    assert statuses[(1, 0)].status_id == 30


def test_fold_in_keeps_first_mastery_and_earliest_creation():
    """A second Demonstrated keeps the first mastery time; created is the earliest."""
    row = _status(_actor(), 30, 3, 5)
    row.fold_in(30, datetime.datetime(2023, 1, 1, tzinfo=datetime.UTC),
                datetime.datetime(2023, 1, 8, tzinfo=datetime.UTC))

    assert row.created == datetime.datetime(2023, 1, 1, tzinfo=datetime.UTC)
    assert row.modified == datetime.datetime(2023, 1, 5, tzinfo=datetime.UTC)


def test_fold_in_partially_attempted_keeps_modified_at_created():
    """A PartiallyAttempted row was never raised, so modified follows the earliest created."""
    row = _status(_actor(), 20, 5)
    row.fold_in(20, datetime.datetime(2023, 1, 2, tzinfo=datetime.UTC),
                datetime.datetime(2023, 1, 2, tzinfo=datetime.UTC))

    assert row.created == row.modified == datetime.datetime(2023, 1, 2, tzinfo=datetime.UTC)


def test_object_tags_drop_the_fixture_id():
    """Object tags carry object_tag_id, not the source tag's fixture id."""
    gen = _competency_generator()

    for course in gen.courses:
        for object_tag in course.get_object_tags():
            assert "id" not in object_tag
            assert "object_tag_id" in object_tag


def _or_rollup(statuses):
    """openedx-core's OR combine of a group's children, None for a child with no status."""
    if all(s is None for s in statuses):
        return None
    if 30 in statuses:
        return 30
    if all(s == 10 for s in statuses):
        return 10
    return 20


def _ancestors(tag_id, tags_by_id):
    """The ids of a tag's taxonomy ancestors."""
    ancestors = set()
    parent_id = tags_by_id[tag_id]["parent_int_id"]
    while parent_id is not None:
        ancestors.add(parent_id)
        parent_id = tags_by_id[parent_id]["parent_int_id"]
    return ancestors


def test_criteria_are_competencies_tagged_on_subsections():
    """
    One criterion per competency tagged on a subsection, unless a taxonomy
    relative already has criteria in that course, ids from the default first
    id, each under a leaf group of its own, with the profile's rule or an
    override's, written as the sink writes them.
    """
    gen = _competency_generator()
    criteria = gen.competency_criteria
    tags_by_id = {t["tag_id"]: t for t in gen.tags}

    assert criteria
    assert [c["id"] for c in criteria] == list(
        range(
            DEFAULT_FIRST_COMPETENCY_CRITERION_ID,
            DEFAULT_FIRST_COMPETENCY_CRITERION_ID + len(criteria),
        )
    )
    assert len({(c["tag_id"], c["object_id"]) for c in criteria}) == len(criteria)

    criterion_tags_by_course: dict = {}
    for c in criteria:
        criterion_tags_by_course.setdefault(c["course_key"], set()).add(c["tag_id"])
    for course in gen.courses:
        criterion_tags = criterion_tags_by_course.get(course.course_id, set())
        # Core's containment rule: no ancestor and descendant both with criteria.
        for tag_id in criterion_tags:
            assert not _ancestors(tag_id, tags_by_id) & criterion_tags
        # Every subsection tag is a criterion, unless a relative holds the course.
        for o in course.get_object_tags():
            if SUBSECTION_BLOCK_MARKER not in o["object_id"]:
                continue
            if o["tag_id"] in criterion_tags:
                assert any(
                    c["tag_id"] == o["tag_id"] and c["object_id"] == o["object_id"]
                    for c in criteria
                )
            else:
                assert any(
                    o["tag_id"] in _ancestors(t, tags_by_id)
                    or t in _ancestors(o["tag_id"], tags_by_id)
                    for t in criterion_tags
                )

    # Course groups and the criteria's leaf groups share one id sequence, and
    # no criterion points at a course group.
    course_groups = {
        (r["tag_id"], r["course_key"]): r["group_id"]
        for r in gen.student_competency_course_statuses
    }
    for key, group_id in course_groups.items():
        assert gen.course_group_ids[key] == group_id
    leaf_ids = [c["leaf_group_id"] for c in criteria]
    course_group_ids = set(gen.course_group_ids.values())
    assert len(set(leaf_ids)) == len(leaf_ids)
    assert not set(leaf_ids) & course_group_ids
    assert sorted(set(leaf_ids) | course_group_ids) == list(
        range(
            DEFAULT_FIRST_COMPETENCY_CRITERIA_GROUP_ID,
            DEFAULT_FIRST_COMPETENCY_CRITERIA_GROUP_ID + gen.num_criteria_groups,
        )
    )
    # Every criterion's course group exists.
    for c in criteria:
        assert (c["tag_id"], c["course_key"]) in gen.course_group_ids

    assert {c["rule_source"] for c in criteria} <= {"profile", "override"}
    for c in criteria:
        payload = json.loads(c["rule_payload"])
        assert c["rule_payload"] == json.dumps(payload, sort_keys=True)
        assert c["rule_type"] == "Grade"
        assert c["archived"] == 0
        if c["rule_source"] == "profile":
            assert c["rule_profile_id"] == DEFAULT_FIRST_COMPETENCY_RULE_PROFILE_ID
            assert payload == COMPETENCY_RULE_PROFILE_PAYLOAD
        else:
            assert c["rule_profile_id"] == 0
            assert payload["value"] in COMPETENCY_CRITERION_OVERRIDE_VALUES


def test_course_statuses_only_in_groups_with_criteria():
    """
    As in core, where a course group status is only rolled up from criteria, every
    course status is in a group with a criterion, so a competency tagged only on
    other blocks, or held off by a taxonomy relative, has none in that course.
    """
    gen = _competency_generator()
    groups_with_criteria = {(c["tag_id"], c["course_key"]) for c in gen.competency_criteria}
    tagged = {
        (o["tag_id"], course.course_id)
        for course in gen.courses
        for o in course.get_object_tags()
    }

    assert gen.student_competency_course_statuses
    assert tagged - groups_with_criteria
    for o in gen.student_competency_course_statuses:
        assert (o["tag_id"], o["course_key"]) in groups_with_criteria
        assert o["group_id"] == gen.course_group_ids[(o["tag_id"], o["course_key"])]


@pytest.mark.parametrize(
    "taxonomy_type,low,high",
    [
        ("competency", *COMPETENCY_SUBSECTION_TAGS_RANGE),
        ("tags", *OBJECT_TAGS_PER_BLOCK_RANGE),
    ],
)
def test_subsection_tags_per_load_type(taxonomy_type, low, high):
    """
    A competency load tags subsections more, since only their competencies get
    criteria and statuses; a "tags" load tags every block alike.
    """
    gen = _competency_generator(taxonomy_type=taxonomy_type)

    for course in gen.courses:
        object_ids = [o["object_id"] for o in course.get_object_tags()]
        for sequential_id in course.sequential_ids:
            location = sequential_id.split("/xblock/")[-1]
            assert SUBSECTION_BLOCK_MARKER in location
            num_tags = object_ids.count(location)
            assert low <= num_tags < high


def test_criterion_statuses_roll_up_to_the_course_status():
    """
    A learner's criterion statuses give their course status through core's OR
    rollup, and start when it does.
    """
    gen = _competency_generator()
    criteria_by_group: dict = {}
    for c in gen.competency_criteria:
        criteria_by_group.setdefault((c["tag_id"], c["course_key"]), []).append(c["id"])
    by_learner: dict = {}
    for s in gen.student_competency_criterion_statuses:
        by_learner.setdefault((s["actor_id"], s["tag_id"], s["course_key"]), {})[
            s["criterion_id"]
        ] = s

    rows = gen.student_competency_criterion_statuses
    assert rows
    assert {s["status_id"] for s in rows} == {10, 30}
    assert [s["id"] for s in rows] == list(
        range(
            DEFAULT_FIRST_STUDENT_COMPETENCY_CRITERION_STATUS_ID,
            DEFAULT_FIRST_STUDENT_COMPETENCY_CRITERION_STATUS_ID + len(rows),
        )
    )
    assert len({(s["actor_id"], s["criterion_id"]) for s in rows}) == len(rows)

    checked = 0
    for course_status in gen.student_competency_course_statuses:
        key = (course_status["actor_id"], course_status["tag_id"], course_status["course_key"])
        group_criteria = criteria_by_group[key[1:]]
        learner = by_learner.pop(key, {})
        statuses = [learner[c]["status_id"] if c in learner else None for c in group_criteria]
        assert _or_rollup(statuses) == course_status["status_id"]
        # No criterion status before the course status, and a Demonstrated course
        # status was reached when its criterion was.
        assert min(s["created"] for s in learner.values()) == course_status["created"]
        if course_status["status_id"] == 30:
            assert course_status["modified"] in {
                s["modified"] for s in learner.values() if s["status_id"] == 30
            }
        checked += 1

    assert checked
    # Every criterion status belongs to a course status.
    assert not by_learner


def _course_status_row(status_id, num_hours_to_mastery=0):
    """A course status for the criterion draw tests, its window a fixed 10 days."""
    created = datetime.datetime(2025, 1, 1, tzinfo=datetime.UTC)
    return StudentCompetencyCourseStatusRow(
        course=SimpleNamespace(course_id="course-v1:org+course+run"),
        tag_id=1,
        actor=Actor(1),
        status_id=status_id,
        created=created,
        modified=created + datetime.timedelta(hours=num_hours_to_mastery),
        latest_activity=created + datetime.timedelta(days=10),
    )


@pytest.mark.parametrize(
    "status_id,num_criteria",
    # PartiallyAttempted needs two criteria: see test_single_criterion_groups_lose_partial.
    [(10, 1), (10, 3), (20, 2), (20, 3), (20, 5), (30, 1), (30, 2), (30, 5)],
)
def test_drawn_criterion_statuses_roll_up(status_id, num_criteria):
    """
    Over one or several criteria, every course status is reached through core's
    OR rollup, attempts land inside the course status window, and a mastery
    lands at the course status's mastery time, even past the window.
    """
    course_status = _course_status_row(status_id, num_hours_to_mastery=24 * 30)
    criteria = [{"id": i} for i in range(num_criteria)]
    num_rows = set()

    for _ in range(200):
        drawn = EventGenerator.draw_criterion_statuses(course_status, criteria)
        by_id = {s.criterion["id"]: s for s in drawn}
        assert len(by_id) == len(drawn)
        statuses = [by_id[c["id"]].status_id if c["id"] in by_id else None for c in criteria]
        assert _or_rollup(statuses) == status_id
        assert min(s.created for s in drawn) == course_status.created
        for s in drawn:
            assert s.actor == course_status.actor
            if s.status_id == 30:
                assert (s.created, s.modified) == (course_status.created, course_status.modified)
            else:
                assert s.created == s.modified
                assert course_status.created <= s.created <= course_status.latest_activity
        num_rows.add(len(drawn))

    # Each criterion the course status doesn't settle is attempted or not on
    # its own, so every count from none of them to all of them shows up.
    settled, unsettled = {
        10: (num_criteria, 0),
        20: (1, num_criteria - 2),
        30: (1, num_criteria - 1),
    }[status_id]
    assert num_rows == set(range(settled, settled + unsettled + 1))


def test_single_criterion_groups_lose_partial():
    """
    A PartiallyAttempted course status over a single criterion, which core
    can't reach, becomes AttemptedNotDemonstrated; one over several stays, and
    so do the other statuses.
    """
    course_key = "course-v1:org+course+run"
    one = {(1, course_key): [{"id": 1}]}
    two = {(1, course_key): [{"id": 1}, {"id": 2}]}

    def matched(status_id, criteria):
        rows = [_course_status_row(status_id)]
        return EventGenerator.match_single_criterion_groups(rows, criteria)[0].status_id

    assert matched(20, one) == 10
    assert matched(20, two) == 20
    assert matched(10, one) == 10
    assert matched(30, one) == 30


def test_first_criterion_profile_and_status_ids():
    """The first_* ids move the fake criterion, rule profile and criterion status ids."""
    gen = _competency_generator(
        first_competency_criterion_id=300,
        first_competency_rule_profile_id=40,
        first_student_competency_criterion_status_id=5000,
    )

    assert gen.competency_criteria[0]["id"] == 300
    assert {
        c["rule_profile_id"] for c in gen.competency_criteria if c["rule_source"] == "profile"
    } == {40}
    assert gen.student_competency_criterion_statuses[0]["id"] == 5000
