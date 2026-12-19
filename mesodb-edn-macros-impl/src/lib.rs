mod datalog;
mod parser;

use proc_macro::TokenStream;
use quote::quote;

/// Parses native EDN syntax with `~{expr}` Rust interpolation into `mesodb_edn_macros::Edn`.
#[proc_macro]
pub fn edn(input: TokenStream) -> TokenStream {
    match parser::parse_edn(input.into()) {
        Ok(node) => {
            let tokens = parser::emit_edn(&node);
            tokens.into()
        }
        Err(err) => err.to_compile_error().into(),
    }
}

/// Parses and compile-time validates a Datalog query into `mesodb_edn_macros::Query<Args>`.
#[proc_macro]
pub fn query(input: TokenStream) -> TokenStream {
    let node = match parser::parse_edn(input.into()) {
        Ok(node) => node,
        Err(err) => return err.to_compile_error().into(),
    };

    let info = match datalog::validate_query(&node) {
        Ok(info) => info,
        Err(err) => return err.to_compile_error().into(),
    };

    let edn_expr = parser::emit_edn(&node);

    // Build the compile-time Args tuple type: (), (Edn,), (Edn, Edn), ...
    let arg_types = (0..info.in_param_count).map(|_| quote!(::mesodb_edn_macros::Edn));
    let args_ty = match info.in_param_count {
        0 => quote!(()),
        1 => quote!((::mesodb_edn_macros::Edn,)),
        _ => quote!((#(#arg_types),*)),
    };

    quote! {
        ::mesodb_edn_macros::Query::<#args_ty>::__new_unchecked(#edn_expr)
    }
    .into()
}
