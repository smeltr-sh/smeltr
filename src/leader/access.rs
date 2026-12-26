//! What an account may do, per area.
//!
//! An area is `shared` or one worker group: the scope every config read and write already names. An account holds
//! one [`Level`] in an area, and each level includes the ones below it, from the roles it holds: a role is a name,
//! the provider groups that give it, and the level it gives in each area. An OIDC account holds the roles its
//! provider's groups give; a local or key account holds the roles an administrator gave it. The built-in
//! [`ADMINISTRATOR`] role holds everything, and is the only way to.
//!
//! The leader decides this on every request, from the names as they stand, so a change to a role reaches everyone
//! holding it on their next request and a change to someone's groups at their next sign-in.
//!
//! A person's agent acts for them with [`AgentPermissions`]: a part of what they hold, never more, so what it may
//! do is the lower of the two in each area and shrinks with them.

use std::collections::BTreeMap;

/// The area every group draws on.
const SHARED: &str = "shared";

/// What a person may do in one area. Ordered: each level includes every level before it.
#[derive(
    Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize, schemars::JsonSchema,
)]
#[serde(rename_all = "lowercase")]
pub enum Level {
    /// Reads the area's configuration and its samples, previews over them, and captures.
    Viewer,
    /// Saves to it on a branch.
    Editor,
    /// Approves and deploys a change to it.
    Deployer,
}

impl Level {
    pub fn as_str(self) -> &'static str {
        match self {
            Level::Viewer => "viewer",
            Level::Editor => "editor",
            Level::Deployer => "deployer",
        }
    }

    pub fn parse(s: &str) -> Option<Level> {
        match s {
            "viewer" => Some(Level::Viewer),
            "editor" => Some(Level::Editor),
            "deployer" => Some(Level::Deployer),
            _ => None,
        }
    }
}

/// The built-in role that holds everything, everywhere. It always exists, and only the groups that give it change.
pub const ADMINISTRATOR: &str = "administrator";

/// A role and what holding it gives.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Role {
    pub name: String,
    /// The provider groups that give it, each exactly as the provider's groups claim names it.
    pub groups: Vec<String>,
    /// Beside the point for [`ADMINISTRATOR`], which holds everything.
    pub areas: BTreeMap<String, Level>,
}

/// The names of the roles `groups` give: each role one of whose groups is among them.
pub fn given_by(roles: &[Role], groups: &[String]) -> Vec<String> {
    roles
        .iter()
        .filter(|role| role.groups.iter().any(|group| groups.contains(group)))
        .map(|role| role.name.clone())
        .collect()
}

/// What one person holds.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Access {
    Administrator,
    /// The highest level held in each area. An area not named is one the person cannot see.
    Areas(BTreeMap<String, Level>),
    /// A person's agent: what `held` holds, no higher in any area than `permissions` give. Never an administrator.
    Agent {
        held: Box<Access>,
        permissions: AgentPermissions,
    },
}

/// Marks a request the leader's agent sends for the person whose session it carries, so the gate judges it by
/// that person's [`AgentPermissions`]. A request extension, which only the leader itself can attach: nothing on the wire
/// becomes one.
#[derive(Clone, Debug)]
pub struct ByAgent {
    /// The conversation the agent works in: the one conversation it may read.
    pub conversation: String,
}

/// How much of what a person holds their agent may use: at most `default` in every area the person holds, or the
/// level `areas` names for that area. With `administrator`, the agent of a person holding the [`ADMINISTRATOR`] role
/// holds that role too, and so everything; for anyone else it gives nothing.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AgentPermissions {
    #[serde(default)]
    pub administrator: bool,
    pub default: Level,
    #[serde(default)]
    pub areas: BTreeMap<String, Level>,
}

impl Default for AgentPermissions {
    /// What a person's agent may use until they say otherwise: reading what they read.
    fn default() -> AgentPermissions {
        AgentPermissions {
            administrator: false,
            default: Level::Viewer,
            areas: BTreeMap::new(),
        }
    }
}

impl AgentPermissions {
    /// The highest level these permissions let an agent use in `area`.
    fn cap(&self, area: &str) -> Level {
        self.areas.get(area).copied().unwrap_or(self.default)
    }

    /// The highest level these permissions give in any area.
    fn highest(&self) -> Level {
        self.areas.values().copied().fold(self.default, Level::max)
    }
}

impl Access {
    /// What an account holds: everything when it holds [`ADMINISTRATOR`], else what the roles it names give, out
    /// of the roles that exist.
    pub fn of(named: &[String], roles: &[Role]) -> Access {
        if named.iter().any(|name| name == ADMINISTRATOR) {
            return Access::Administrator;
        }
        let held = roles.iter().filter(|role| named.contains(&role.name));
        let mut areas = BTreeMap::new();
        for role in held {
            for (area, level) in &role.areas {
                let at = areas.entry(area.clone()).or_insert(*level);
                *at = (*at).max(*level);
            }
        }
        Access::Areas(areas)
    }

    /// What `self`'s agent holds, given the agent permissions `self` gives it.
    pub fn for_agent(self, permissions: AgentPermissions) -> Access {
        if permissions.administrator && self.is_administrator() {
            return self;
        }
        Access::Agent {
            held: Box::new(self),
            permissions,
        }
    }

    pub fn is_administrator(&self) -> bool {
        matches!(self, Access::Administrator)
    }

    /// The level held in `area`, if any.
    ///
    /// Anyone holding any area reads `shared` as well: a group's configuration is read merged with it, and a
    /// group's routes name shared pipelines, so a group cannot be read without it.
    pub fn level(&self, area: &str) -> Option<Level> {
        match self {
            Access::Administrator => Some(Level::Deployer),
            Access::Areas(areas) => {
                let named = areas.get(area).copied();
                if area == SHARED && !areas.is_empty() {
                    return Some(named.unwrap_or(Level::Viewer));
                }
                named
            }
            Access::Agent { held, permissions } => {
                let level = held.level(area)?;
                Some(level.min(permissions.cap(area)))
            }
        }
    }

    /// Whether `need` is held in `area`.
    pub fn allows(&self, area: &str, need: Level) -> bool {
        self.level(area).is_some_and(|held| held >= need)
    }

    /// The areas `self` reads, or `None` when it reads every one.
    pub(crate) fn viewed(&self) -> Option<Vec<String>> {
        match self {
            Access::Administrator => None,
            Access::Areas(areas) => Some(areas.keys().cloned().collect()),
            // An agent reads every area its person reads: its permissions cap its level there, not which areas.
            Access::Agent { held, .. } => held.viewed(),
        }
    }

    /// Whether `need` is held in at least one area.
    pub fn somewhere(&self, need: Level) -> bool {
        match self {
            Access::Administrator => true,
            Access::Areas(areas) => areas.values().any(|held| *held >= need),
            Access::Agent { held, permissions } => match held.as_ref() {
                // Every area is held, so the permissions' own highest level is held somewhere.
                Access::Administrator => permissions.highest() >= need,
                Access::Areas(areas) => areas.keys().any(|area| self.allows(area, need)),
                Access::Agent { .. } => held.somewhere(need) && permissions.highest() >= need,
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn role(name: &str, areas: &[(&str, Level)]) -> Role {
        Role {
            name: name.into(),
            groups: vec![name.into()],
            areas: areas.iter().map(|(a, l)| (a.to_string(), *l)).collect(),
        }
    }

    fn groups(names: &[&str]) -> Vec<String> {
        names.iter().map(|s| s.to_string()).collect()
    }

    /// Model, point 3: the administrator role holds everything, whatever the other roles say.
    #[test]
    fn the_administrator_role_holds_everything_whatever_the_other_roles_say() {
        let roles = [role("smeltr-payments", &[("payments", Level::Viewer)])];
        let access = Access::of(&groups(&["smeltr-payments", ADMINISTRATOR]), &roles);
        assert_eq!(access, Access::Administrator);
        assert!(access.allows("anything", Level::Deployer));
    }

    /// Model, point 3: an account without the administrator role holds only what its roles give, however it signs
    /// in.
    #[test]
    fn an_account_without_the_administrator_role_holds_only_what_its_roles_give() {
        let roles = [role("smeltr-payments", &[("payments", Level::Viewer)])];
        let access = Access::of(&groups(&["smeltr-payments"]), &roles);
        assert!(!access.is_administrator());
        assert_eq!(access.level("payments"), Some(Level::Viewer));
        assert_eq!(Access::of(&[], &roles), Access::Areas(BTreeMap::new()));
    }

    /// A role's name is not a group: only the groups it lists give it, and one group may give several.
    #[test]
    fn the_groups_a_role_lists_give_it_and_its_name_does_not() {
        let mut payments = role("payments", &[("payments", Level::Viewer)]);
        payments.groups = groups(&["smeltr-payments", "smeltr-oncall"]);
        let mut oncall = role("oncall", &[]);
        oncall.groups = groups(&["smeltr-oncall"]);
        let roles = [payments, oncall];
        assert_eq!(given_by(&roles, &groups(&["payments"])), Vec::<String>::new());
        assert_eq!(given_by(&roles, &groups(&["smeltr-payments"])), groups(&["payments"]));
        assert_eq!(
            given_by(&roles, &groups(&["smeltr-oncall"])),
            groups(&["payments", "oncall"])
        );
    }

    #[test]
    fn an_account_holds_the_highest_level_its_roles_give_in_each_area() {
        let roles = [
            role(
                "smeltr-storefront",
                &[("storefront", Level::Deployer), ("search", Level::Editor)],
            ),
            role(
                "smeltr-oncall",
                &[("storefront", Level::Viewer), ("payments", Level::Viewer)],
            ),
            role("smeltr-payments", &[("payments", Level::Deployer)]),
        ];
        let access = Access::of(&groups(&["smeltr-storefront", "smeltr-oncall"]), &roles);
        assert_eq!(access.level("storefront"), Some(Level::Deployer));
        assert_eq!(access.level("search"), Some(Level::Editor));
        assert_eq!(access.level("payments"), Some(Level::Viewer));
        assert_eq!(access.level("default"), None);
    }

    #[test]
    fn a_role_that_does_not_exist_gives_nothing() {
        let roles = [role("smeltr-payments", &[("payments", Level::Deployer)])];
        let access = Access::of(&groups(&["everyone"]), &roles);
        assert_eq!(access, Access::Areas(BTreeMap::new()));
        assert!(!access.somewhere(Level::Viewer));
        assert_eq!(access.level(SHARED), None);
    }

    /// A group is read merged with shared, so holding any area reads shared too -- and no more than reads it.
    #[test]
    fn holding_any_area_reads_shared() {
        let roles = [role("smeltr-search", &[("search", Level::Deployer)])];
        let access = Access::of(&groups(&["smeltr-search"]), &roles);
        assert!(access.allows(SHARED, Level::Viewer));
        assert!(!access.allows(SHARED, Level::Editor));
    }

    fn upto(default: Level, areas: &[(&str, Level)]) -> AgentPermissions {
        AgentPermissions {
            administrator: false,
            default,
            areas: areas.iter().map(|(a, l)| (a.to_string(), *l)).collect(),
        }
    }

    #[test]
    fn an_agent_holds_the_lower_of_its_person_and_its_permissions() {
        let roles = [role("r", &[("payments", Level::Deployer), ("search", Level::Viewer)])];
        let person = Access::of(&groups(&["r"]), &roles);
        let agent = person.for_agent(upto(
            Level::Viewer,
            &[("payments", Level::Editor), ("search", Level::Deployer)],
        ));
        assert_eq!(agent.level("payments"), Some(Level::Editor));
        assert_eq!(
            agent.level("search"),
            Some(Level::Viewer),
            "agent permissions never raise their person"
        );
        assert_eq!(
            agent.level("default"),
            None,
            "nor reaches an area its person cannot see"
        );
        assert_eq!(agent.level(SHARED), Some(Level::Viewer));
        assert!(agent.somewhere(Level::Editor));
        assert!(!agent.somewhere(Level::Deployer));
        assert!(!agent.is_administrator());
    }

    #[test]
    fn an_administrators_agent_is_no_administrator_unless_its_permissions_say_so() {
        let agent = Access::Administrator.for_agent(AgentPermissions::default());
        assert!(!agent.is_administrator());
        assert!(agent.allows("anything", Level::Viewer));
        assert!(!agent.allows("anything", Level::Editor));
        assert!(!agent.somewhere(Level::Editor));
        assert!(
            Access::Administrator
                .for_agent(upto(Level::Viewer, &[("payments", Level::Deployer)]))
                .somewhere(Level::Deployer)
        );
        let administrator = AgentPermissions {
            administrator: true,
            ..AgentPermissions::default()
        };
        assert!(Access::Administrator.for_agent(administrator).is_administrator());
    }

    #[test]
    fn administrator_in_agent_permissions_gives_nothing_to_anyone_else() {
        let roles = [role("r", &[("payments", Level::Deployer)])];
        let person = Access::of(&groups(&["r"]), &roles);
        let agent = person.for_agent(AgentPermissions {
            administrator: true,
            ..upto(Level::Editor, &[])
        });
        assert!(!agent.is_administrator());
        assert_eq!(agent.level("payments"), Some(Level::Editor));
        assert_eq!(agent.level("search"), None);
    }

    #[test]
    fn each_level_includes_the_ones_below_it() {
        let roles = [role("r", &[("payments", Level::Editor)])];
        let access = Access::of(&groups(&["r"]), &roles);
        assert!(access.allows("payments", Level::Viewer));
        assert!(access.allows("payments", Level::Editor));
        assert!(!access.allows("payments", Level::Deployer));
        assert!(access.somewhere(Level::Editor));
        assert!(!access.somewhere(Level::Deployer));
    }
}
