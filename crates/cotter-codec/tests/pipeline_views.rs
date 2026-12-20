//! Generated pipeline views for codec enums.

use std::sync::Arc;

use cotter_codec::{
	__private::pipeline::{Pipeline, PipelineContext, PromisedOp},
	Codec,
};

#[allow(clippy::upper_case_acronyms)]
#[derive(Codec)]
enum VariantNames {
	SELF,
	Type(u32),
}

#[derive(Codec)]
struct Job {
	id: u32,
}

#[allow(non_camel_case_types)]
struct JobPipeline;

#[derive(Codec)]
enum Choice {
	One(u32),
	Two,
}

#[allow(non_camel_case_types)]
struct ChoicePipeline;

#[allow(non_camel_case_types)]
#[derive(Codec)]
enum KeywordPayloads {
	Gen(u32),
	r#type(String),
	Idle,
}

#[derive(Codec)]
enum Action {
	Ready {
		number: u32,
	},
	Idle,
}

#[derive(Codec)]
struct ActionReady {
	other: u32,
}

#[derive(Codec)]
enum A {
	BV0Ready {
		number: u32,
	},
	Idle,
}

#[derive(Codec)]
enum AV0B {
	Ready {
		other: u32,
	},
	Idle,
}

#[derive(Codec)]
struct Child {
	number: u32,
}

mod nested {
	use super::Child;
	use cotter_codec::Codec;

	#[derive(Codec)]
	enum Reply {
		Found {
			child: super::Child,
		},
		Idle,
	}

	pub fn compile_pipeline() {
		let _ = std::any::TypeId::of::<Reply>();
		let _ = std::any::TypeId::of::<Child>();
	}
}

#[test]
fn generated_view_names_do_not_collide_with_user_types() {
	let _ = (JobPipeline, ChoicePipeline);
	let context = PipelineContext::new(Arc::new(()));
	let job = <Job as Pipeline>::pipeline(&context);
	let _: cotter_codec::__private::pipeline::NoPipeline = job.id;
	let choice = <Choice as Pipeline>::pipeline(&context);
	let _ = choice.one();
	let _ = ActionReady {
		other: 0,
	};
	let action = <Action as Pipeline>::pipeline(&context);
	let _: cotter_codec::__private::pipeline::NoPipeline = action.ready().number;
	let _ = <A as Pipeline>::pipeline(&context);
	let _ = <AV0B as Pipeline>::pipeline(&context);
	nested::compile_pipeline();
}

#[derive(Codec)]
struct OptionalThenCap {
	maybe: Option<u32>,
	child: Child,
}

#[test]
fn unpinned_struct_paths_use_cumulative_wire_ordinals() {
	use cotter_codec::__private::pipeline::PromisePath;

	let context = PipelineContext::new(Arc::new(()));
	let view = <OptionalThenCap as Pipeline>::pipeline(&context);
	let _: Option<cotter_codec::__private::pipeline::NoPipeline> = view.maybe;
	let _ = view.child;
	let value = OptionalThenCap {
		maybe: Some(1),
		child: Child {
			number: 2,
		},
	};
	assert!(value.resolve_promise(&[PromisedOp::field(0)]).expect("option field").is_none());
	assert_eq!(
		value.resolve_promise(&[PromisedOp::field(1)]).expect_err("second option ordinal"),
		cotter_codec::__private::pipeline::PromisePathError::InvalidPath
	);
	assert!(value.resolve_promise(&[PromisedOp::field(2)]).expect("child field").is_none());
}

#[test]
fn named_variant_views_keep_function_local_type_scope() {
	type LocalValue = u32;
	#[derive(Codec)]
	enum LocalReply {
		Found {
			value: LocalValue,
		},
		Idle,
	}
	let context = PipelineContext::new(Arc::new(()));
	let view = <LocalReply as Pipeline>::pipeline(&context);
	let _: cotter_codec::__private::pipeline::NoPipeline = view.found().value;
}

#[test]
fn unit_variant_keywords_do_not_need_accessors_and_keywords_are_raw() {
	let context = PipelineContext::new(Arc::new(()));
	let view = <VariantNames as Pipeline>::pipeline(&context);
	let _ = view.r#type();
}

#[test]
fn payload_variant_keywords_and_raw_identifiers_get_raw_accessors() {
	let context = PipelineContext::new(Arc::new(()));
	let view = <KeywordPayloads as Pipeline>::pipeline(&context);
	let _: cotter_codec::__private::pipeline::NoPipeline = view.r#gen();
	let _: cotter_codec::__private::pipeline::NoPipeline = view.r#type();
}
